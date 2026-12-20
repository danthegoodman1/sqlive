//! An index of read sets that finds the ones an event may affect without
//! testing each one.
//!
//! Each conjunction of a table's filter registers under one column and
//! collation, or in the table's bucket if no constraint is usable. Equalities
//! use SQLite's equality keys. Bounds on the same column and collation
//! combine into a range. One-sided ranges use ordered maps and two-sided
//! ranges use an interval tree pruned by the maximum upper bound of each
//! subtree.
//!
//! Internally, each entry owns a compact `u32` slot id so every bucket stores
//! 4-byte ids instead of duplicating keys, candidate verification is an `O(1)`
//! slice lookup, and anchor places are derived from the stored read set on
//! removal instead of duplicated per entry.

use crate::compare::{Collation, EqKey, compare, eq_key};
use crate::constraints::{Condition, Conjunction, Constraint, Filter};
use crate::event::{CommitEvent, Row, RowChange};
use crate::read_set::ReadSet;
use crate::schema::lowercase;
use rusqlite::types::{Value, ValueRef};
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

/// Read sets by key, such as a subscription id.
pub struct ReadSetIndex<K> {
    by_key: BTreeMap<K, u32>,
    slots: Vec<Option<Slot<K>>>,
    free: Vec<u32>,
    /// Slot ids whose read set every commit affects.
    every_commit: BTreeSet<u32>,
    /// By lowercase table name.
    tables: BTreeMap<Arc<str>, TableIndex>,
}

struct Slot<K> {
    key: K,
    read_set: ReadSet,
}

/// One registration within a table's index.
#[derive(Clone, PartialEq, Eq)]
enum Place {
    Whole,
    Equal(ColumnKey, EqKey),
    From(ColumnKey, Ordered),
    Upto(ColumnKey, Ordered),
    Interval(ColumnKey, Ordered, Ordered),
    Null(ColumnKey),
}

/// A lowercase column name and the collation its conditions compare with.
type ColumnKey = (Arc<str>, Collation);

/// Compact bucket of slot ids: avoids allocating a `BTreeSet` when only one
/// read set sits under a key (as with per-user or per-id subscriptions).
enum Bucket {
    One(u32),
    Many(BTreeSet<u32>),
}

impl Bucket {
    fn insert(&mut self, id: u32) {
        match self {
            Bucket::One(existing) if *existing == id => {}
            Bucket::One(existing) => {
                let mut set = BTreeSet::new();
                set.insert(*existing);
                set.insert(id);
                *self = Bucket::Many(set);
            }
            Bucket::Many(set) => {
                set.insert(id);
            }
        }
    }

    /// Removes `id` and returns whether the bucket is now empty.
    fn remove(&mut self, id: u32) -> bool {
        match self {
            Bucket::One(existing) => *existing == id,
            Bucket::Many(set) => {
                set.remove(&id);
                if set.len() == 1 {
                    let only = *set.iter().next().expect("len 1");
                    *self = Bucket::One(only);
                    false
                } else {
                    set.is_empty()
                }
            }
        }
    }

    fn extend_into(&self, out: &mut Vec<u32>) {
        match self {
            Bucket::One(id) => out.push(*id),
            Bucket::Many(set) => out.extend(set.iter().copied()),
        }
    }

    fn for_each(&self, mut f: impl FnMut(u32)) {
        match self {
            Bucket::One(id) => f(*id),
            Bucket::Many(set) => {
                for &id in set {
                    f(id);
                }
            }
        }
    }
}

struct TableIndex {
    /// Slot ids that depend on any row of the table.
    whole: BTreeSet<u32>,
    columns: BTreeMap<ColumnKey, ColumnIndex>,
}

struct ColumnIndex {
    /// Conditions an equal value may meet.
    equal: BTreeMap<EqKey, Bucket>,
    /// Conditions a value at or above the bound may meet.
    from: BTreeMap<Ordered, Bucket>,
    /// Conditions a value at or below the bound may meet.
    upto: BTreeMap<Ordered, Bucket>,
    /// Two-sided range conditions `[low, high]`, pruned by subtree max `high`.
    intervals: IntervalTree,
    /// Conditions a `NULL` may meet, beyond those under `EqKey::Null`.
    null: BTreeSet<u32>,
}

/// A value ordered by SQLite's comparison under a built-in collation; the
/// keys of one map share their collation.
#[derive(Clone, Debug)]
struct Ordered {
    value: Value,
    collation: Collation,
}

impl PartialEq for Ordered {
    fn eq(&self, other: &Ordered) -> bool {
        self.cmp(other).is_eq()
    }
}

impl Eq for Ordered {}

impl PartialOrd for Ordered {
    fn partial_cmp(&self, other: &Ordered) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Ordered {
    fn cmp(&self, other: &Ordered) -> Ordering {
        compare(&self.value, &other.value, self.collation)
    }
}

/// Augmented AVL interval tree keyed by `(low, high)`. Keeping both bounds
/// in the node avoids a separate map allocation for every distinct low.
/// The subtree maximum prunes ranges whose upper bound falls below the value.
#[derive(Default)]
struct IntervalTree {
    root: Option<Box<IntervalNode>>,
}

struct IntervalNode {
    low: Ordered,
    high: Ordered,
    bucket: Bucket,
    max_high: Ordered,
    height: u8,
    left: Option<Box<IntervalNode>>,
    right: Option<Box<IntervalNode>>,
}

impl IntervalNode {
    fn new(low: Ordered, high: Ordered, id: u32) -> Box<IntervalNode> {
        Box::new(IntervalNode {
            low,
            high: high.clone(),
            bucket: Bucket::One(id),
            max_high: high,
            height: 1,
            left: None,
            right: None,
        })
    }

    fn height(node: Option<&IntervalNode>) -> u8 {
        node.map_or(0, |n| n.height)
    }

    fn update(&mut self) {
        self.height =
            1 + Self::height(self.left.as_deref()).max(Self::height(self.right.as_deref()));
        let mut max_high = &self.high;
        if let Some(left) = &self.left {
            max_high = max_high.max(&left.max_high);
        }
        if let Some(right) = &self.right {
            max_high = max_high.max(&right.max_high);
        }
        self.max_high.clone_from(max_high);
    }

    fn balance_factor(&self) -> i16 {
        i16::from(Self::height(self.left.as_deref()))
            - i16::from(Self::height(self.right.as_deref()))
    }

    fn rotate_right(mut y: Box<IntervalNode>) -> Box<IntervalNode> {
        let mut x = y.left.take().expect("left child");
        y.left = x.right.take();
        y.update();
        x.right = Some(y);
        x.update();
        x
    }

    fn rotate_left(mut x: Box<IntervalNode>) -> Box<IntervalNode> {
        let mut y = x.right.take().expect("right child");
        x.right = y.left.take();
        x.update();
        y.left = Some(x);
        y.update();
        y
    }

    fn rebalance(mut node: Box<IntervalNode>) -> Box<IntervalNode> {
        node.update();
        let balance = node.balance_factor();
        if balance > 1 {
            if node.left.as_ref().is_some_and(|l| l.balance_factor() < 0) {
                let left = node.left.take().expect("left child");
                node.left = Some(Self::rotate_left(left));
            }
            return Self::rotate_right(node);
        }
        if balance < -1 {
            if node.right.as_ref().is_some_and(|r| r.balance_factor() > 0) {
                let right = node.right.take().expect("right child");
                node.right = Some(Self::rotate_right(right));
            }
            return Self::rotate_left(node);
        }
        node
    }

    fn insert(
        node: Option<Box<IntervalNode>>,
        low: Ordered,
        high: Ordered,
        id: u32,
    ) -> Box<IntervalNode> {
        let Some(mut node) = node else {
            return Self::new(low, high, id);
        };
        match (&low, &high).cmp(&(&node.low, &node.high)) {
            Ordering::Less => {
                node.left = Some(Self::insert(node.left.take(), low, high, id));
                Self::rebalance(node)
            }
            Ordering::Greater => {
                node.right = Some(Self::insert(node.right.take(), low, high, id));
                Self::rebalance(node)
            }
            Ordering::Equal => {
                node.bucket.insert(id);
                node
            }
        }
    }

    fn remove(
        node: Option<Box<IntervalNode>>,
        low: &Ordered,
        high: &Ordered,
        id: u32,
    ) -> Option<Box<IntervalNode>> {
        let mut node = node?;
        match (low, high).cmp(&(&node.low, &node.high)) {
            Ordering::Less => {
                node.left = Self::remove(node.left.take(), low, high, id);
                Some(Self::rebalance(node))
            }
            Ordering::Greater => {
                node.right = Self::remove(node.right.take(), low, high, id);
                Some(Self::rebalance(node))
            }
            Ordering::Equal => {
                if !node.bucket.remove(id) {
                    return Some(node);
                }
                match (node.left.take(), node.right.take()) {
                    (None, right) => right,
                    (left, None) => left,
                    (Some(left), Some(right)) => {
                        let (mut successor, right) = Self::take_min(right);
                        successor.left = Some(left);
                        successor.right = right;
                        Some(Self::rebalance(successor))
                    }
                }
            }
        }
    }

    fn take_min(mut node: Box<IntervalNode>) -> (Box<IntervalNode>, Option<Box<IntervalNode>>) {
        match node.left.take() {
            None => {
                let right = node.right.take();
                (node, right)
            }
            Some(left) => {
                let (min, new_left) = Self::take_min(left);
                node.left = new_left;
                (min, Some(Self::rebalance(node)))
            }
        }
    }

    fn stab(&self, value: &Ordered, out: &mut Vec<u32>) {
        if self.max_high < *value {
            return;
        }
        if let Some(left) = &self.left {
            left.stab(value, out);
        }
        if self.low <= *value {
            if self.high >= *value {
                self.bucket.extend_into(out);
            }
            if let Some(right) = &self.right {
                right.stab(value, out);
            }
        }
    }

    fn extend_all(&self, out: &mut Vec<u32>) {
        if let Some(left) = &self.left {
            left.extend_all(out);
        }
        self.bucket.extend_into(out);
        if let Some(right) = &self.right {
            right.extend_all(out);
        }
    }

    fn for_each(&self, f: &mut impl FnMut(u32)) {
        if let Some(left) = &self.left {
            left.for_each(f);
        }
        self.bucket.for_each(&mut *f);
        if let Some(right) = &self.right {
            right.for_each(f);
        }
    }
}

impl IntervalTree {
    fn is_empty(&self) -> bool {
        self.root.is_none()
    }

    fn insert(&mut self, low: Ordered, high: Ordered, id: u32) {
        self.root = Some(IntervalNode::insert(self.root.take(), low, high, id));
    }

    fn remove(&mut self, low: &Ordered, high: &Ordered, id: u32) {
        self.root = IntervalNode::remove(self.root.take(), low, high, id);
    }

    fn stab(&self, value: &Ordered, out: &mut Vec<u32>) {
        if let Some(root) = &self.root {
            root.stab(value, out);
        }
    }

    fn extend_all(&self, out: &mut Vec<u32>) {
        if let Some(root) = &self.root {
            root.extend_all(out);
        }
    }

    fn for_each(&self, mut f: impl FnMut(u32)) {
        if let Some(root) = &self.root {
            root.for_each(&mut f);
        }
    }
}

/// Index the tightest bounds on the first range's column, including a
/// filled LIMIT window in the same ordering. An explicit range rejects
/// NULL even if the window sorts NULLs first. The index includes both
/// endpoints and the full filter checks strict inequalities on lookup.
fn range_place(anchor: &Constraint, terms: &[Constraint]) -> Place {
    let collation = anchor.collation;
    let mut low = None;
    let mut high = None;
    for term in terms {
        if term.collation != collation || term.column != anchor.column {
            continue;
        }
        let (lower, upper) = match &term.condition {
            Condition::Range(range) => (
                range.low.as_ref().map(|(v, _)| v),
                range.high.as_ref().map(|(v, _)| v),
            ),
            Condition::Window {
                boundary,
                descending,
                ..
            } if !matches!(boundary, Value::Null) => {
                if *descending {
                    (Some(boundary), None)
                } else {
                    (None, Some(boundary))
                }
            }
            _ => continue,
        };
        if let Some(v) = lower
            && low.is_none_or(|old| compare(v, old, collation).is_gt())
        {
            low = Some(v);
        }
        if let Some(v) = upper
            && high.is_none_or(|old| compare(v, old, collation).is_lt())
        {
            high = Some(v);
        }
    }
    let column = (anchor.column.clone(), collation);
    let ordered = |value: &Value| Ordered {
        value: value.clone(),
        collation,
    };
    match (low, high) {
        (Some(lo), Some(hi)) => Place::Interval(column, ordered(lo), ordered(hi)),
        (Some(lo), None) => Place::From(column, ordered(lo)),
        (None, Some(hi)) => Place::Upto(column, ordered(hi)),
        (None, None) => Place::Whole,
    }
}

/// Where one conjunction registers: under its first equality on a value,
/// else its first `IS NULL`, else its first bound, else the whole table.
/// `None` when the conjunction matches no row.
fn places(conjunction: &Conjunction) -> Option<Vec<Place>> {
    let column = |constraint: &Constraint| (constraint.column.clone(), constraint.collation);
    let mut bounded = None;
    let mut null = None;
    for constraint in &conjunction.constraints {
        let key = |value: &Value| eq_key(ValueRef::from(value), constraint.collation);
        match &constraint.condition {
            Condition::Never => return None,
            Condition::Eq(value) => {
                return Some(vec![Place::Equal(column(constraint), key(value))]);
            }
            Condition::OneOf(values) => {
                return Some(
                    values
                        .iter()
                        .map(|value| Place::Equal(column(constraint), key(value)))
                        .collect(),
                );
            }
            Condition::Is(value) => {
                return Some(vec![Place::Equal(column(constraint), key(value))]);
            }
            Condition::IsNull if null.is_none() => {
                null = Some(vec![Place::Equal(column(constraint), EqKey::Null)]);
            }
            Condition::Range(_) if bounded.is_none() => {
                bounded = Some(vec![range_place(constraint, &conjunction.constraints)]);
            }
            Condition::Window {
                boundary,
                descending,
                nulls_first,
            } if bounded.is_none() && !matches!(boundary, Value::Null) => {
                let bound = Ordered {
                    value: boundary.clone(),
                    collation: constraint.collation,
                };
                let mut window = vec![if *descending {
                    Place::From(column(constraint), bound)
                } else {
                    Place::Upto(column(constraint), bound)
                }];
                if *nulls_first {
                    window.push(Place::Null(column(constraint)));
                }
                bounded = Some(window);
            }
            _ => {}
        }
    }
    Some(null.or(bounded).unwrap_or_else(|| vec![Place::Whole]))
}

/// Visits every `(table_key, Place)` under which `read_set` registers.
fn for_each_place(read_set: &ReadSet, mut f: impl FnMut(&Arc<str>, Place)) {
    for table in read_set.tables() {
        let name = table.key_arc();
        match table.filter() {
            Filter::All => f(name, Place::Whole),
            Filter::One(conjunction) => {
                if let Some(ps) = places(conjunction) {
                    for place in ps {
                        f(name, place);
                    }
                }
            }
            Filter::AnyOf(conjunctions) => {
                for conjunction in conjunctions {
                    if let Some(ps) = places(conjunction) {
                        for place in ps {
                            f(name, place);
                        }
                    }
                }
            }
        }
    }
}

/// Fast check for whether replacing `old` with `new` keeps the exact same
/// index registrations (the common case when a `LIMIT` window shifts on a
/// re-run).
fn same_places(old: &ReadSet, new: &ReadSet) -> bool {
    if old.every_commit() != new.every_commit() {
        return false;
    }
    let mut old_places = Vec::new();
    for_each_place(old, |table, place| old_places.push((table.clone(), place)));
    let mut new_places = Vec::new();
    for_each_place(new, |table, place| new_places.push((table.clone(), place)));
    old_places == new_places
}

/// Deduplicates matched slot ids: uses a small set for single-change events
/// and a dense bitset for multi-change batches.
enum Found {
    Small(BTreeSet<u32>),
    Bits { bits: Vec<u64>, ids: Vec<u32> },
}

impl Found {
    fn new(slot_count: usize, changes: usize) -> Found {
        if changes > 16 && slot_count > 0 {
            Found::Bits {
                bits: vec![0u64; slot_count.div_ceil(64)],
                ids: Vec::new(),
            }
        } else {
            Found::Small(BTreeSet::new())
        }
    }

    fn contains(&self, id: u32) -> bool {
        match self {
            Found::Small(set) => set.contains(&id),
            Found::Bits { bits, .. } => {
                let idx = id as usize;
                (bits[idx >> 6] & (1u64 << (idx & 63))) != 0
            }
        }
    }

    fn insert(&mut self, id: u32) {
        match self {
            Found::Small(set) => {
                set.insert(id);
            }
            Found::Bits { bits, ids } => {
                let idx = id as usize;
                let mask = 1u64 << (idx & 63);
                if (bits[idx >> 6] & mask) == 0 {
                    bits[idx >> 6] |= mask;
                    ids.push(id);
                }
            }
        }
    }

    fn into_keys<K: Ord + Clone>(self, slots: &[Option<Slot<K>>]) -> Vec<K> {
        let mut keys: Vec<K> = match self {
            Found::Small(set) => set
                .into_iter()
                .map(|id| slots[id as usize].as_ref().expect("live slot").key.clone())
                .collect(),
            Found::Bits { ids, .. } => ids
                .into_iter()
                .map(|id| slots[id as usize].as_ref().expect("live slot").key.clone())
                .collect(),
        };
        keys.sort_unstable();
        keys
    }
}

impl<K: Ord + Clone> Default for ReadSetIndex<K> {
    fn default() -> ReadSetIndex<K> {
        ReadSetIndex::new()
    }
}

impl<K: Ord + Clone> ReadSetIndex<K> {
    pub fn new() -> ReadSetIndex<K> {
        ReadSetIndex {
            by_key: BTreeMap::new(),
            slots: Vec::new(),
            free: Vec::new(),
            every_commit: BTreeSet::new(),
            tables: BTreeMap::new(),
        }
    }

    pub fn len(&self) -> usize {
        self.by_key.len()
    }

    pub fn is_empty(&self) -> bool {
        self.by_key.is_empty()
    }

    pub fn get(&self, key: &K) -> Option<&ReadSet> {
        let &id = self.by_key.get(key)?;
        self.slots[id as usize].as_ref().map(|slot| &slot.read_set)
    }

    /// Adds `key`'s read set, replacing any it had.
    pub fn insert(&mut self, key: K, read_set: ReadSet) {
        if let Some(&id) = self.by_key.get(&key) {
            let slot = self.slots[id as usize].as_mut().expect("live slot");
            if same_places(&slot.read_set, &read_set) {
                slot.read_set = read_set;
                return;
            }
            let old = std::mem::replace(&mut slot.read_set, read_set);
            self.unregister(id, &old);
            let read_set = &self.slots[id as usize]
                .as_ref()
                .expect("live slot")
                .read_set;
            register_places(&mut self.every_commit, &mut self.tables, id, read_set);
            return;
        }
        let id = match self.free.pop() {
            Some(id) => {
                self.slots[id as usize] = Some(Slot {
                    key: key.clone(),
                    read_set,
                });
                id
            }
            None => {
                let id = u32::try_from(self.slots.len()).expect("read-set index capacity");
                self.slots.push(Some(Slot {
                    key: key.clone(),
                    read_set,
                }));
                id
            }
        };
        self.by_key.insert(key, id);
        let read_set = &self.slots[id as usize]
            .as_ref()
            .expect("live slot")
            .read_set;
        register_places(&mut self.every_commit, &mut self.tables, id, read_set);
    }

    /// Removes `key`'s read set, returning it.
    pub fn remove(&mut self, key: &K) -> Option<ReadSet> {
        let id = self.by_key.remove(key)?;
        let slot = self.slots[id as usize].take().expect("live slot");
        self.free.push(id);
        self.unregister(id, &slot.read_set);
        Some(slot.read_set)
    }

    fn unregister(&mut self, id: u32, read_set: &ReadSet) {
        if read_set.every_commit() {
            self.every_commit.remove(&id);
        }
        for_each_place(read_set, |table, place| {
            if let Some(index) = self.tables.get_mut(table.as_ref()) {
                index.take(id, &place);
                if index.whole.is_empty() && index.columns.is_empty() {
                    self.tables.remove(table.as_ref());
                }
            }
        });
    }

    /// The keys whose read sets `event` intersects, in key order.
    pub fn affected<'a>(&'a self, event: &'a CommitEvent) -> impl Iterator<Item = K> + 'a {
        let found: Box<dyn Iterator<Item = K> + 'a> = if event.schema_changed {
            Box::new(
                self.by_key
                    .iter()
                    .filter(|&(_, &id)| self.predates(id, event))
                    .map(|(key, _)| key.clone()),
            )
        } else {
            Box::new(self.changed(event).into_iter())
        };
        found
    }

    /// Whether `id`'s result is older than `event`; a newer one already
    /// reflects it.
    fn predates(&self, id: u32, event: &CommitEvent) -> bool {
        self.slot(id).read_set.version() < event.version
    }

    fn slot(&self, id: u32) -> &Slot<K> {
        self.slots[id as usize].as_ref().expect("live slot")
    }

    /// The keys older than `event` that every commit affects, or that one
    /// of its changes does, in key order.
    fn changed(&self, event: &CommitEvent) -> Vec<K> {
        let mut found = Found::new(self.slots.len(), event.changes.len());
        for &id in &self.every_commit {
            if self.predates(id, event) {
                found.insert(id);
            }
        }
        // A table the event names whole affects each key registered under
        // it whose result reads the table's rows.
        for table in &event.whole_tables {
            if let Some(index) = self.tables.get(lowercase(table).as_ref()) {
                index.for_each_slot(|id| {
                    if !found.contains(id) {
                        let read_set = &self.slot(id).read_set;
                        if read_set.version() < event.version && read_set.reads_rows_of(table) {
                            found.insert(id);
                        }
                    }
                });
            }
        }
        // Each changed table's keys that depend on any of its rows, with
        // the table's changes.
        let mut whole: BTreeMap<&str, (&BTreeSet<u32>, Vec<&RowChange>)> = BTreeMap::new();
        let mut candidates: Vec<u32> = Vec::new();
        for change in &event.changes {
            let Some((table, index)) = self.tables.get_key_value(lowercase(&change.table).as_ref())
            else {
                continue;
            };
            if !index.whole.is_empty() {
                let (_, changes) = whole
                    .entry(table.as_ref())
                    .or_insert_with(|| (&index.whole, Vec::new()));
                changes.push(change);
            }
            for ((column, collation), keys) in &index.columns {
                for row in [&change.old, &change.new].into_iter().flatten() {
                    keys.candidates(row, column, *collation, &mut candidates);
                }
            }
            // The old and new rows, and several columns, can find one key.
            if candidates.len() > 1 {
                candidates.sort_unstable();
                candidates.dedup();
            }
            for id in candidates.drain(..) {
                if !found.contains(id) {
                    let read_set = &self.slot(id).read_set;
                    if read_set.version() < event.version && read_set.affected_by(change) {
                        found.insert(id);
                    }
                }
            }
        }
        for (ids, changes) in whole.into_values() {
            for &id in ids {
                if !found.contains(id) {
                    let read_set = &self.slot(id).read_set;
                    if read_set.version() < event.version
                        && changes.iter().any(|change| read_set.affected_by(change))
                    {
                        found.insert(id);
                    }
                }
            }
        }
        found.into_keys(&self.slots)
    }
}

fn register_places(
    every_commit: &mut BTreeSet<u32>,
    tables: &mut BTreeMap<Arc<str>, TableIndex>,
    id: u32,
    read_set: &ReadSet,
) {
    if read_set.every_commit() {
        every_commit.insert(id);
    }
    for_each_place(read_set, |table, place| {
        let index = tables.entry(table.clone()).or_insert_with(|| TableIndex {
            whole: BTreeSet::new(),
            columns: BTreeMap::new(),
        });
        index.add(id, place);
    });
}

impl TableIndex {
    /// Calls `f` for every slot id registered under the table (possibly more
    /// than once).
    fn for_each_slot(&self, mut f: impl FnMut(u32)) {
        for &id in &self.whole {
            f(id);
        }
        for column in self.columns.values() {
            for bucket in column
                .equal
                .values()
                .chain(column.from.values())
                .chain(column.upto.values())
            {
                bucket.for_each(&mut f);
            }
            column.intervals.for_each(&mut f);
            for &id in &column.null {
                f(id);
            }
        }
    }

    fn column(&mut self, column: ColumnKey) -> &mut ColumnIndex {
        self.columns.entry(column).or_insert_with(|| ColumnIndex {
            equal: BTreeMap::new(),
            from: BTreeMap::new(),
            upto: BTreeMap::new(),
            intervals: IntervalTree::default(),
            null: BTreeSet::new(),
        })
    }

    fn add(&mut self, id: u32, place: Place) {
        fn put<M: Ord>(map: &mut BTreeMap<M, Bucket>, at: M, id: u32) {
            map.entry(at)
                .and_modify(|bucket| bucket.insert(id))
                .or_insert(Bucket::One(id));
        }
        match place {
            Place::Whole => {
                self.whole.insert(id);
            }
            Place::Equal(column, eq) => put(&mut self.column(column).equal, eq, id),
            Place::From(column, bound) => put(&mut self.column(column).from, bound, id),
            Place::Upto(column, bound) => put(&mut self.column(column).upto, bound, id),
            Place::Interval(column, low, high) => {
                self.column(column).intervals.insert(low, high, id);
            }
            Place::Null(column) => {
                self.column(column).null.insert(id);
            }
        }
    }

    fn take(&mut self, id: u32, place: &Place) {
        fn take_from<M: Ord>(map: &mut BTreeMap<M, Bucket>, at: &M, id: u32) {
            if let Some(bucket) = map.get_mut(at)
                && bucket.remove(id)
            {
                map.remove(at);
            }
        }
        let column = match place {
            Place::Whole => {
                self.whole.remove(&id);
                return;
            }
            Place::Equal(column, _)
            | Place::From(column, _)
            | Place::Upto(column, _)
            | Place::Interval(column, ..)
            | Place::Null(column) => column,
        };
        let Some(index) = self.columns.get_mut(column) else {
            return;
        };
        match place {
            Place::Equal(_, eq) => take_from(&mut index.equal, eq, id),
            Place::From(_, bound) => take_from(&mut index.from, bound, id),
            Place::Upto(_, bound) => take_from(&mut index.upto, bound, id),
            Place::Interval(_, low, high) => index.intervals.remove(low, high, id),
            Place::Null(_) => {
                index.null.remove(&id);
            }
            Place::Whole => {}
        }
        if index.equal.is_empty()
            && index.from.is_empty()
            && index.upto.is_empty()
            && index.intervals.is_empty()
            && index.null.is_empty()
        {
            self.columns.remove(column);
        }
    }
}

impl ColumnIndex {
    /// Adds the slot ids whose conditions on `column`, under `collation`, the
    /// row's value may meet.
    fn candidates(&self, row: &Row, column: &str, collation: Collation, found: &mut Vec<u32>) {
        let value = match row.get(column) {
            // A row without the column, or text that converted lossily, may
            // meet any condition.
            None => None,
            Some(Value::Text(text)) if text.contains('\u{FFFD}') => None,
            Some(value) => Some(value),
        };
        let Some(value) = value else {
            for bucket in self.equal.values() {
                bucket.extend_into(found);
            }
            for bucket in self.from.values() {
                bucket.extend_into(found);
            }
            for bucket in self.upto.values() {
                bucket.extend_into(found);
            }
            self.intervals.extend_all(found);
            found.extend(&self.null);
            return;
        };
        if !self.equal.is_empty()
            && let Some(bucket) = self.equal.get(&eq_key(ValueRef::from(value), collation))
        {
            bucket.extend_into(found);
        }
        if matches!(value, Value::Null) {
            found.extend(&self.null);
            return;
        }
        if self.from.is_empty() && self.upto.is_empty() && self.intervals.is_empty() {
            return;
        }
        let ordered = Ordered {
            value: value.clone(),
            collation,
        };
        if !self.from.is_empty() {
            for (_, bucket) in self.from.range(..=&ordered) {
                bucket.extend_into(found);
            }
        }
        if !self.upto.is_empty() {
            for (_, bucket) in self.upto.range(&ordered..) {
                bucket.extend_into(found);
            }
        }
        self.intervals.stab(&ordered, found);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Range;

    fn ord(n: i64) -> Ordered {
        Ordered {
            value: Value::Integer(n),
            collation: Collation::Binary,
        }
    }

    #[test]
    fn separate_bounds_register_as_one_interval() {
        let from = |n| {
            Condition::Range(Box::new(Range {
                low: Some((Value::Integer(n), true)),
                high: None,
            }))
        };
        let upto = |n| {
            Condition::Range(Box::new(Range {
                low: None,
                high: Some((Value::Integer(n), false)),
            }))
        };
        let window = |n, descending| Condition::Window {
            boundary: Value::Integer(n),
            descending,
            nulls_first: true,
        };
        for conditions in [
            vec![from(10), upto(20)],
            vec![upto(20), from(10)],
            vec![from(0), upto(30), from(10), upto(20)],
            vec![from(10), window(20, false)],
            vec![upto(20), window(10, true)],
        ] {
            let constraints = conditions
                .into_iter()
                .map(|condition| Constraint {
                    column: "ts".into(),
                    collation: Collation::Binary,
                    condition,
                })
                .collect();
            let places = places(&Conjunction { constraints }).unwrap();
            assert!(matches!(places.as_slice(), [Place::Interval(_, low, high)]
                if *low == ord(10) && *high == ord(20)));
        }
    }

    fn verify_avl(node: Option<&IntervalNode>) -> (u8, Option<Ordered>) {
        let Some(node) = node else {
            return (0, None);
        };
        let (lh, lm) = verify_avl(node.left.as_deref());
        let (rh, rm) = verify_avl(node.right.as_deref());
        assert!((i16::from(lh) - i16::from(rh)).abs() <= 1, "unbalanced");
        assert_eq!(node.height, 1 + lh.max(rh));
        let mut expected_max = node.high.clone();
        if let Some(m) = lm
            && m > expected_max
        {
            expected_max = m;
        }
        if let Some(m) = rm
            && m > expected_max
        {
            expected_max = m;
        }
        assert_eq!(node.max_high, expected_max);
        (node.height, Some(expected_max))
    }

    #[test]
    fn interval_tree_matches_brute_force_and_stays_balanced() {
        let mut tree = IntervalTree::default();
        let mut model: BTreeMap<u32, (i64, i64)> = BTreeMap::new();
        let mut state = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        for step in 0..3000 {
            let id = (next() % 120) as u32;
            if next() % 3 != 0 {
                if let Some((old_lo, old_hi)) = model.remove(&id) {
                    tree.remove(&ord(old_lo), &ord(old_hi), id);
                }
                let lo = (next() % 40) as i64 - 10;
                // Include inverted ranges (`lo > hi`) occasionally.
                let hi = if next() % 10 == 0 {
                    lo - 2
                } else {
                    lo + (next() % 15) as i64
                };
                tree.insert(ord(lo), ord(hi), id);
                model.insert(id, (lo, hi));
            } else if let Some((old_lo, old_hi)) = model.remove(&id) {
                tree.remove(&ord(old_lo), &ord(old_hi), id);
            }
            verify_avl(tree.root.as_deref());
            let probe = (next() % 60) as i64 - 15;
            let mut got = Vec::new();
            tree.stab(&ord(probe), &mut got);
            got.sort_unstable();
            let expected: Vec<u32> = model
                .iter()
                .filter(|&(_, &(lo, hi))| lo <= probe && probe <= hi)
                .map(|(&id, _)| id)
                .collect();
            assert_eq!(got, expected, "step {step}, probe {probe}");
        }
    }
}
