//! Persistent reverse index. Only the small set of indexed column combinations
//! and the matching candidates need to be read after waking a tenant.
use super::{ColumnKey, Place, index_value, visit_places};
use crate::codec::{Decoder, Encoder};
use crate::compare::{EqKey, eq_key};
use crate::read_set::template;
use crate::schema::lowercase;
use crate::{Collation, CommitEvent, Error, ReadSet, Result, Row, RowChange, Value};
use rusqlite::{Connection, OptionalExtension, types::ValueRef};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

/// A single owner's private SQLite index of queries, each with one or more
/// read sets. Keep this file separate from the application database. Apply
/// events in order and discard cached pages on any gap or index failure.
///
/// Changes are visible to [Self::affected] immediately. [Self::flush] commits
/// them together. Dropping the store rolls back any unflushed changes.
pub struct ReadSetStore {
    db: Connection,
}

// One field per distinct table, ordered list of columns and lookup mode.
// A field id of zero is reserved for every-commit dependencies.
const SCHEMA: &str = "
    CREATE TABLE shapes (id INTEGER PRIMARY KEY, shape BLOB UNIQUE NOT NULL, refs INTEGER NOT NULL);
    CREATE TABLE entries (
        id INTEGER PRIMARY KEY, tag INTEGER NOT NULL, name TEXT NOT NULL,
        template INTEGER NOT NULL REFERENCES shapes(id), data BLOB NOT NULL
    );
    CREATE INDEX by_tag ON entries(tag);
    CREATE TRIGGER release_shape AFTER DELETE ON entries BEGIN
        UPDATE shapes SET refs=refs-1 WHERE id=old.template;
    END;
    CREATE TABLE fields (
        id INTEGER PRIMARY KEY, tbl TEXT NOT NULL, mode INTEGER NOT NULL, cols BLOB NOT NULL,
        UNIQUE (tbl, mode, cols)
    );
    CREATE TABLE members (
        field INTEGER NOT NULL, bound INTEGER NOT NULL,
        entry INTEGER NOT NULL REFERENCES entries(id) ON DELETE CASCADE,
        PRIMARY KEY (field, bound, entry)
    ) WITHOUT ROWID;
    CREATE INDEX by_entry ON members(entry);
    PRAGMA application_id = 0x53514c49;
    PRAGMA user_version = 1;
";

impl ReadSetStore {
    /// Opens a new or existing catalog. Use one owner per catalog.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let db = Connection::open(path)?;
        let pragma = |name| db.pragma_query_value(None, name, |row| row.get::<_, i64>(0));
        let create = match (pragma("application_id")?, pragma("user_version")?) {
            (0x53514c49, 1) => false,
            (0, 0) if !db.prepare("SELECT 1 FROM sqlite_schema")?.exists([])? => true,
            _ => {
                return Err(Error::Unsupported(
                    "not a SqLive read set store or unsupported version".into(),
                ));
            }
        };
        db.execute_batch(
            "PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL; PRAGMA foreign_keys = ON;",
        )?;
        if create {
            db.execute_batch("BEGIN IMMEDIATE")?;
            db.execute_batch(SCHEMA)?;
            db.execute_batch("COMMIT")?;
        }
        Ok(Self { db })
    }

    /// Replaces all the read sets for a key. An empty slice removes the key.
    /// An error discards all changes since the last successful flush.
    pub fn set(&mut self, key: &str, reads: &[ReadSet]) -> Result<()> {
        if self.db.is_autocommit() {
            self.db.execute_batch("BEGIN IMMEDIATE")?;
        }
        self.replace(key, reads).inspect_err(|_| self.discard())
    }

    fn replace(&self, key: &str, reads: &[ReadSet]) -> Result<()> {
        let db = &self.db;
        // Index a compact tag rather than a second copy of every long query
        // key. Always compare the full key, including on a tag collision.
        let tag = i64::from_le_bytes(
            blake3::hash(key.as_bytes()).as_bytes()[..8]
                .try_into()
                .unwrap(),
        );
        db.prepare_cached("DELETE FROM entries WHERE tag=? AND name=?")?
            .execute((tag, key))?;
        for read in reads {
            let (shape, bindings) = template::split(read.clone());
            let template: i64 = db
                .prepare_cached(
                    "INSERT INTO shapes(shape,refs) VALUES (?,1)
                     ON CONFLICT(shape) DO UPDATE SET refs=refs+1 RETURNING id",
                )?
                .query_row([shape], |row| row.get(0))?;
            let entry = db
                .prepare_cached("INSERT INTO entries (tag,name,template,data) VALUES (?,?,?,?)")?
                .insert((tag, key, template, bindings))?;
            let mut add = db.prepare_cached("INSERT OR IGNORE INTO members VALUES (?,?,?)")?;
            if read.every_commit() {
                add.execute((0, 0, entry))?;
                continue;
            }
            visit_places(read, equality, |table, place| -> Result<()> {
                let (mode, cols, bounds) = registration(place);
                let field = self.field(table.key_arc(), mode, &cols)?;
                for bound in bounds {
                    add.execute((field, bound, entry))?;
                }
                Ok(())
            })?;
        }
        Ok(())
    }

    fn field(&self, table: &str, mode: i64, columns: &[ColumnKey]) -> Result<i64> {
        let mut bytes = Encoder::new(b"");
        for (name, collation) in columns {
            bytes.bytes(name.as_bytes());
            bytes.bytes(collation.name().as_bytes());
        }
        let bytes = bytes.finish();
        let params = (table, mode, &bytes);
        let id = self
            .db
            .prepare_cached("SELECT id FROM fields WHERE tbl=? AND mode=? AND cols=?")?
            .query_row(params, |r| r.get(0))
            .optional()?;
        Ok(match id {
            Some(id) => id,
            None => self
                .db
                .prepare_cached("INSERT INTO fields(tbl,mode,cols) VALUES (?,?,?)")?
                .insert(params)?,
        })
    }

    /// Durably commits all staged registrations and removals as one transaction.
    pub fn flush(&mut self) -> Result<()> {
        if !self.db.is_autocommit() {
            self.db
                .execute_batch(
                    "DELETE FROM shapes WHERE refs=0;
                     DELETE FROM fields WHERE NOT EXISTS (SELECT 1 FROM members WHERE field=fields.id);
                     COMMIT;",
                )
                .inspect_err(|_| self.discard())?;
        }
        Ok(())
    }

    fn discard(&self) {
        let _ = self.db.execute_batch("ROLLBACK");
    }

    /// The distinct keys for which at least one saved read set intersects
    /// this commit, in key order. No application data is read.
    pub fn affected(&self, event: &CommitEvent) -> Result<Vec<String>> {
        let mut found = BTreeSet::new();
        let mut check = |row: &rusqlite::Row<'_>, changes: &[&RowChange]| -> Result<()> {
            let data = row
                .get_ref(1)?
                .as_blob()
                .map_err(|_| Error::InvalidReadSet)?;
            let shape = row
                .get_ref(2)?
                .as_blob()
                .map_err(|_| Error::InvalidReadSet)?;
            let read = template::restore(shape, data).ok_or(Error::InvalidReadSet)?;
            let hit = if changes.is_empty() {
                read.intersects(event)
            } else {
                // Each point lookup found only these changes. Avoid rescanning
                // the entire transaction for every distinct equality key.
                read.version() < event.version
                    && changes.iter().any(|change| read.affected_by(change))
            };
            if hit {
                found.insert(row.get::<_, String>(0)?);
            }
            Ok(())
        };
        if event.schema_changed {
            let mut all = self.db.prepare_cached(
                "SELECT name,data,shape FROM entries JOIN shapes ON template=shapes.id",
            )?;
            let mut rows = all.query([])?;
            while let Some(row) = rows.next()? {
                check(row, &[])?;
            }
        } else {
            let mut select = self.db.prepare_cached(
                "SELECT name,data,shape FROM members JOIN entries ON entries.id=members.entry
                 JOIN shapes ON template=shapes.id
                 WHERE field=? AND bound BETWEEN ? AND ?",
            )?;
            self.probes(event, |probe, changes| {
                let mut rows = select.query(probe)?;
                while let Some(row) = rows.next()? {
                    check(row, changes)?;
                }
                Ok(())
            })?;
        }
        Ok(found.into_iter().collect())
    }

    fn probes(
        &self,
        event: &CommitEvent,
        mut scan: impl FnMut((i64, i64, i64), &[&RowChange]) -> Result<()>,
    ) -> Result<()> {
        scan((0, 0, 0), &[])?;
        let mut fields = self
            .db
            .prepare_cached("SELECT id, mode, cols FROM fields WHERE tbl=?")?;
        let mut tables = BTreeMap::new();
        for change in &event.changes {
            let rows = tables
                .entry(lowercase(&change.table))
                .or_insert_with(Vec::new);
            rows.push(change);
        }
        for table in &event.whole_tables {
            tables.insert(lowercase(table), vec![]);
        }
        for (name, changes) in tables {
            let mut list = fields.query([name.as_ref()])?;
            while let Some(row) = list.next()? {
                let id = row.get(0)?;
                let mode = row.get(1)?;
                let cols = row
                    .get_ref(2)?
                    .as_blob()
                    .map_err(|_| Error::InvalidReadSet)?;
                let columns = columns(cols).ok_or(Error::InvalidReadSet)?;
                if changes.is_empty() || mode == WHOLE {
                    scan((id, i64::MIN, i64::MAX), &[])?;
                    continue;
                }
                let mut points = BTreeMap::new();
                let mut range: Option<(i64, i64)> = None;
                'rows: for change in &changes {
                    for image in [&change.old, &change.new].into_iter().flatten() {
                        let Some((lo, hi)) = probe(mode, &columns, image) else {
                            range = Some((i64::MIN, i64::MAX));
                            break 'rows;
                        };
                        if mode == LOWER || mode == UPPER {
                            // All one-sided probes share an endpoint. Scan their
                            // union once, even for a transaction changing many rows.
                            let (a, b) = range.unwrap_or((lo, hi));
                            range = Some((a.min(lo), b.max(hi)));
                        } else {
                            points.entry(lo).or_insert_with(Vec::new).push(*change);
                        }
                    }
                }
                if let Some((lo, hi)) = range {
                    scan((id, lo, hi), &[])?;
                } else {
                    for (key, group) in points {
                        scan((id, key, key), &group)?;
                    }
                }
            }
        }
        Ok(())
    }
}

fn columns(bytes: &[u8]) -> Option<Vec<ColumnKey>> {
    let mut data = Decoder::new(bytes, b"")?;
    let mut result = vec![];
    while !data.done() {
        result.push((data.text()?.into(), Collation::from_name(data.text()?)?));
    }
    Some(result)
}

// Versions of the store fix the encoding and the hash, independently of
// the platform's default hasher. Every candidate gets the full filter test.
fn equality(value: &Value, collation: Collation, prefix: Option<u64>) -> u64 {
    if let (Value::Integer(i), None) = (value, prefix) {
        return *i as u64;
    }
    let mut hash = blake3::Hasher::new();
    if let Some(prefix) = prefix {
        hash.update(&prefix.to_le_bytes());
    }
    match value {
        // Hash large binary values directly from the row.
        Value::Text(t) if collation == Collation::Binary => hash.update(t.as_bytes()),
        Value::Blob(bytes) => hash.update(bytes),
        _ => match eq_key(ValueRef::from(value), collation) {
            EqKey::Int(i) if prefix.is_none() => return i as u64,
            EqKey::Null => hash.update(&[0]),
            EqKey::Int(i) => hash.update(&i.to_le_bytes()),
            EqKey::Real(r) => hash.update(&r.to_le_bytes()),
            EqKey::Text(text) | EqKey::Blob(text) => hash.update(&text),
        },
    };
    u64::from_le_bytes(hash.finalize().as_bytes()[..8].try_into().unwrap())
}

const WHOLE: i64 = -4;
const EQUAL: i64 = -3;
const LOWER: i64 = -2;
const UPPER: i64 = -1;

// Ranks preserve order. Combining nearby values (including values sharing
// a long prefix) only adds candidates. Integer timestamps keep unit precision.
fn rank(value: &Value, collation: Collation) -> i64 {
    const LIMIT: i64 = 1 << 62;
    let prefix = |bytes: &[u8], fold: bool| {
        let mut data = [0; 8];
        let n = bytes.len().min(8);
        data[..n].copy_from_slice(&bytes[..n]);
        if fold {
            data.make_ascii_lowercase();
        }
        (u64::from_be_bytes(data) >> 3) as i64
    };
    match value {
        Value::Null => i64::MIN,
        Value::Integer(i) => (*i).clamp(-LIMIT, LIMIT - 1),
        Value::Real(r) => (*r as i64).clamp(-LIMIT, LIMIT - 1),
        Value::Text(text) => {
            let text = match collation {
                Collation::Rtrim => text.trim_end_matches(' '),
                _ => text,
            };
            LIMIT + prefix(text.as_bytes(), collation == Collation::NoCase)
        }
        Value::Blob(blob) => LIMIT + LIMIT / 2 + prefix(blob, false),
    }
}

// A two-sided interval spans at most two adjacent bins at its chosen
// power-of-two width. A point probes just one bin per distinct width.
fn registration(place: Place) -> (i64, Vec<ColumnKey>, Vec<i64>) {
    match place {
        Place::Whole => (WHOLE, vec![], vec![0]),
        Place::Equal(col, key) => (EQUAL, vec![col], vec![key as i64]),
        Place::Compound(cols, (a, b)) => {
            (EQUAL, cols.into_vec(), vec![(a.rotate_left(17) ^ b) as i64])
        }
        Place::Null(col) => (
            EQUAL,
            vec![col],
            vec![equality(&Value::Null, Collation::Binary, None) as i64],
        ),
        Place::From(col, v) => (LOWER, vec![col], vec![rank(&v.value, v.collation)]),
        Place::Upto(col, v) => (UPPER, vec![col], vec![rank(&v.value, v.collation)]),
        Place::Interval(col, low, high) => {
            let a = rank(&low.value, low.collation);
            let b = rank(&high.value, high.collation);
            let shift = a.abs_diff(b).checked_ilog2().map_or(0, |n| (n + 1).min(63));
            let mut bounds = vec![a >> shift, b >> shift];
            bounds.dedup();
            (shift.into(), vec![col], bounds)
        }
    }
}

fn probe(mode: i64, columns: &[ColumnKey], row: &Row) -> Option<(i64, i64)> {
    let ((name, collation), rest) = columns.split_first()?;
    let first = index_value(row.get(name))?;
    if mode == EQUAL {
        let key = equality(first, *collation, None);
        let mut tail = None;
        for (name, collation) in rest {
            tail = Some(equality(index_value(row.get(name))?, *collation, tail));
        }
        let key = tail.map_or(key, |rest| key.rotate_left(17) ^ rest) as i64;
        return Some((key, key));
    }
    let value = rank(first, *collation);
    match mode {
        LOWER => Some((i64::MIN, value)),
        UPPER => Some((value, i64::MAX)),
        0..=63 => Some((value >> mode, value >> mode)),
        _ => None,
    }
}
