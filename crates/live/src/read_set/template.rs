//! A template is a read set with version zero and positional operands. The
//! index shares it by identity. Only the version and operands vary per slot.
//! Access the template only with its bindings when comparing registrations.

use super::{Filter, ReadSet, RowChange, TableRead, Tables, Value, Version};
use crate::Condition;
use crate::codec::{Decoder, Encoder};
use std::collections::BTreeMap;
use std::sync::{Arc, OnceLock};

#[derive(Default)]
pub(crate) struct Templates {
    // Compare the entire canonical encoding, even if two checksums coincide.
    shapes: BTreeMap<Vec<u8>, Arc<ReadSet>>,
    // Reuse the allocation for inline operands across inserts.
    scratch: Vec<Value>,
}

pub(crate) struct Indexed {
    shape: Arc<ReadSet>,
    version: Version,
    values: Values,
    // Only the borrowed Rust get() needs a stable address for the full set.
    expanded: OnceLock<Box<ReadSet>>,
}

// One predicate, and a pair of integer predicates (including full chat
// windows), are common enough to keep inline.
enum Values {
    One(Value),
    Pair(i64, i64),
    Other(Box<[Value]>),
}

impl Values {
    fn with<R>(&self, f: impl FnOnce(&[Value]) -> R) -> R {
        match self {
            Self::One(v) => f(std::slice::from_ref(v)),
            Self::Pair(a, b) => f(&[Value::Integer(*a), Value::Integer(*b)]),
            Self::Other(values) => f(values),
        }
    }
}

// Traverse operands in exactly the same order when extracting and restoring
// them. The operator, collation, group boundaries, range inclusivity, window
// order, and all table/column flags stay in the shape.
fn operands(set: &mut ReadSet, mut visit: impl FnMut(&mut Value)) {
    let tables = match &mut set.tables {
        Tables::Empty => return,
        Tables::One(table) => std::slice::from_mut(table),
        Tables::Many(tables) => tables.as_mut(),
    };
    for table in tables {
        let groups = match &mut table.filter {
            Filter::All => continue,
            Filter::One(group) => std::slice::from_mut(group),
            Filter::AnyOf(groups) => groups.as_mut(),
        };
        for term in groups.iter_mut().flat_map(|g| &mut g.constraints) {
            match &mut term.condition {
                Condition::Eq(v) | Condition::Is(v) | Condition::Window { boundary: v, .. } => {
                    visit(v)
                }
                Condition::OneOf(values) => values.iter_mut().for_each(&mut visit),
                Condition::Range(range) => {
                    for (v, _) in range.low.iter_mut().chain(&mut range.high) {
                        visit(v);
                    }
                }
                Condition::Never | Condition::NotNull | Condition::IsNull => {}
            }
        }
    }
}

// The disk index shares a shape by its canonical bytes. Operand order is
// part of the store format. The standalone read set wire format stays intact.
pub(crate) fn split(mut set: ReadSet) -> (Vec<u8>, Vec<u8>) {
    let mut data = Encoder::new(&std::mem::take(&mut set.version).to_le_bytes());
    operands(&mut set, |v| {
        data.value(v);
        *v = Value::Integer(0);
    });
    (set.to_bytes(), data.finish())
}

pub(crate) fn restore(shape: &[u8], data: &[u8]) -> Option<ReadSet> {
    let mut set = ReadSet::from_bytes(shape).ok()?;
    let mut data = Decoder::new(data, b"")?;
    set.version = Version::from_le_bytes(data.take()?);
    let mut valid = true;
    operands(&mut set, |v| match data.value() {
        Some(value) => *v = value,
        None => valid = false,
    });
    (valid && data.done()).then_some(set)
}

pub(crate) fn resolve<'a>(values: &'a [Value], operand: &Value) -> &'a Value {
    let Value::Integer(i) = operand else {
        unreachable!("template operand")
    };
    &values[*i as usize]
}

impl Templates {
    fn intern(&mut self, shape: ReadSet) -> Arc<ReadSet> {
        // A single parameterized query needs no encoding or tree lookup.
        if self.shapes.len() == 1
            && let Some((_, only)) = self.shapes.first_key_value()
            && **only == shape
        {
            return only.clone();
        }
        self.shapes
            .entry(shape.to_bytes())
            .or_insert_with(|| Arc::new(shape))
            .clone()
    }

    pub(crate) fn store(&mut self, mut set: ReadSet) -> Indexed {
        let version = std::mem::take(&mut set.version);
        let values = &mut self.scratch;
        operands(&mut set, |v| {
            let position = Value::Integer(values.len() as i64);
            values.push(std::mem::replace(v, position));
        });
        let values = match values.as_slice() {
            [_] => Values::One(values.pop().unwrap()),
            [Value::Integer(a), Value::Integer(b)] => {
                let pair = Values::Pair(*a, *b);
                values.clear();
                pair
            }
            _ => Values::Other(std::mem::take(values).into_boxed_slice()),
        };
        Indexed {
            shape: self.intern(set),
            version,
            values,
            expanded: OnceLock::new(),
        }
    }

    fn release(&mut self, entry: &Indexed) {
        // Only this map and live slots hold references to the shape.
        if Arc::strong_count(&entry.shape) == 2 {
            self.shapes.remove(&entry.shape.to_bytes());
        }
    }

    pub(crate) fn replace(&mut self, entry: &mut Indexed, set: ReadSet) {
        // Keep the old shape available for reuse even if this is its only slot.
        let old = std::mem::replace(entry, self.store(set));
        self.release(&old);
    }

    pub(crate) fn take(&mut self, mut entry: Indexed) -> ReadSet {
        self.release(&entry);
        match entry.expanded.take() {
            Some(set) => *set,
            None => entry.expand(),
        }
    }
}

impl Indexed {
    pub(crate) fn with_bindings<T>(&self, f: impl FnOnce(&ReadSet, &[Value]) -> T) -> T {
        self.values.with(|values| f(&self.shape, values))
    }

    pub(crate) fn version(&self) -> Version {
        self.version
    }

    pub(crate) fn reads_rows_of(&self, table: &str) -> bool {
        self.shape.reads_rows_of(table)
    }

    pub(crate) fn table(&self, name: &str) -> Option<&TableRead> {
        self.shape.table(name)
    }

    pub(crate) fn affected_by(&self, change: &RowChange) -> bool {
        self.values
            .with(|values| self.shape.affected_by_with(change, |v| resolve(values, v)))
    }

    pub(crate) fn matches_rows(&self, table: &TableRead, change: &RowChange) -> bool {
        self.values
            .with(|values| table.matches_rows(change, |v| resolve(values, v)))
    }

    pub(crate) fn get(&self) -> &ReadSet {
        self.expanded.get_or_init(|| Box::new(self.expand()))
    }

    pub(crate) fn expand(&self) -> ReadSet {
        let mut set = (*self.shape).clone();
        set.version = self.version;
        self.values.with(|values| {
            operands(&mut set, |v| *v = resolve(values, v).clone());
        });
        set
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::read_set::Recorded;
    use crate::{Collation, Constraint};

    fn query(version: Version, collation: Collation, value: Value) -> ReadSet {
        let mut columns = Recorded::new("messages");
        columns.record("user_id");
        let filter = Filter::one(vec![Constraint {
            column: "user_id".into(),
            collation,
            condition: Condition::Eq(value),
        }]);
        ReadSet::new(
            version,
            Tables::One(TableRead::new(columns.finish(), filter)),
            false,
        )
    }

    #[test]
    fn shares_only_the_shape_and_releases_it_with_the_last_entry() {
        let mut pool = Templates::default();
        let left = query(1, Collation::Binary, Value::Integer(1));
        let right = query(2, Collation::Binary, Value::Text("dan".into()));
        let a = pool.store(left.clone());
        let b = pool.store(right.clone());
        let c = pool.store(query(1, Collation::NoCase, Value::Text("Dan".into())));
        assert!(Arc::ptr_eq(&a.shape, &b.shape));
        assert!(!Arc::ptr_eq(&a.shape, &c.shape));
        assert_eq!(pool.shapes.len(), 2);
        assert_eq!(b.expand(), right);
        assert!(b.expanded.get().is_none());
        assert_eq!(a.get(), &left);
        assert_eq!(pool.take(a), left);
        assert_eq!(pool.shapes.len(), 2);
        assert_eq!(pool.take(b), right);
        assert_eq!(pool.shapes.len(), 1);
        pool.take(c);
        assert!(pool.shapes.is_empty());
    }
}
