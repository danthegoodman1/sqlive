//! Each table gets a number in first-touch order. Its first change carries
//! the layout, so even interleaved changes share one set of column names.

use super::{CommitEvent, Op, Row, RowChange, RowColumns};
use crate::codec::{Decoder, Encoder};
use crate::{Error, Result};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

const HEADER: &[u8] = b"SQLE\x01";

impl CommitEvent {
    /// Encodes a SqLive commit, including the old and new values of changed
    /// rows. Keep these bytes private to trusted consumers of this database.
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = Encoder::new(HEADER);
        out.0.extend_from_slice(&self.version.to_le_bytes());
        out.0.push(self.schema_changed.into());
        out.len(self.whole_tables.len());
        for name in &self.whole_tables {
            out.bytes(name.as_bytes());
        }
        let mut tables = BTreeMap::new();
        out.len(self.changes.len());
        for change in &self.changes {
            let next = tables.len();
            let id = *tables.entry(&*change.table).or_insert(next);
            out.len(id);
            if id == next {
                out.bytes(change.table.as_bytes());
                out.0.push(change.rowid.is_some().into());
                let row = change.old.as_ref().or(change.new.as_ref());
                let columns = row.map_or(&[][..], Row::columns);
                out.len(columns.len());
                for column in columns {
                    out.bytes(column.as_bytes());
                }
            }
            out.0.push(match change.op {
                Op::Insert => 0,
                Op::Update => 1,
                Op::Delete => 2,
            });
            if let Some(rowid) = change.rowid {
                out.0.extend_from_slice(&rowid.to_le_bytes());
            }
            for row in change.old.iter().chain(&change.new) {
                for value in row.values() {
                    out.value(value);
                }
            }
        }
        out.finish()
    }

    /// Restores a trusted event without opening SQLite. Returns
    /// [`Error::InvalidCommitEvent`] for malformed or unsupported encodings.
    /// Check the database identity and follow every version in order. Replay
    /// missing events or re-query if there is a gap.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        Decoder::new(bytes, HEADER)
            .and_then(|mut decoder| decoder.event())
            .ok_or(Error::InvalidCommitEvent)
    }
}

struct Layout {
    table: Arc<str>,
    has_rowid: bool,
    columns: Arc<RowColumns>,
}

impl Decoder<'_> {
    fn event(&mut self) -> Option<CommitEvent> {
        let version = u64::from_le_bytes(self.take()?);
        let schema_changed = self.flag()?;
        let mut names = BTreeSet::new();
        let whole_tables = self.list(|d| Some(d.identifier(&mut names)?.to_owned()))?;
        if version == 0 || !whole_tables.is_sorted() {
            return None;
        }
        let mut layouts = Vec::new();
        let changes = self.list(|d| {
            let id = d.len()?;
            if id == layouts.len() {
                let table = Arc::from(d.identifier(&mut names)?);
                let has_rowid = d.flag()?;
                let mut seen = BTreeSet::new();
                let columns = d.list(|d| Some(d.identifier(&mut seen)?.to_owned()))?;
                if columns.is_empty() {
                    return None;
                }
                layouts.push(Layout {
                    table,
                    has_rowid,
                    columns: Arc::new(RowColumns::new(columns.into_boxed_slice())),
                });
            }
            d.change(layouts.get(id)?)
        })?;
        if !self.done() || schema_changed && (!whole_tables.is_empty() || !changes.is_empty()) {
            return None;
        }
        Some(CommitEvent {
            version,
            schema_changed,
            changes,
            whole_tables,
        })
    }

    fn identifier(&mut self, seen: &mut BTreeSet<String>) -> Option<&str> {
        let name = self.text()?;
        (!name.contains('\0') && seen.insert(name.to_ascii_lowercase())).then_some(name)
    }

    fn change(&mut self, layout: &Layout) -> Option<RowChange> {
        let op = self.byte()?;
        let rowid = if layout.has_rowid {
            Some(i64::from_le_bytes(self.take()?))
        } else {
            None
        };
        let mut row = || {
            let columns = &layout.columns;
            let values = columns
                .names
                .iter()
                .map(|_| self.value())
                .collect::<Option<_>>()?;
            Some(Row::new(columns.clone(), values))
        };
        let (op, old, new) = match op {
            0 => (Op::Insert, None, Some(row()?)),
            1 => (Op::Update, Some(row()?), Some(row()?)),
            2 => (Op::Delete, Some(row()?), None),
            _ => return None,
        };
        Some(RowChange {
            table: layout.table.clone(),
            op,
            rowid,
            old,
            new,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_malformed_payloads_even_with_a_valid_checksum() {
        // Version 2, INSERT INTO t(k) VALUES(42), rowid 1.
        let data = b"SQLE\x01\x02\0\0\0\0\0\0\0\0\0\x01\0\x01t\x01\x01\x01k\0\x01\0\0\0\0\0\0\0\x01\x2a\0\0\0\0\0\0\0";
        let decode = |bytes: &[u8]| CommitEvent::from_bytes(&Encoder(bytes.to_vec()).finish());
        assert!(decode(data).is_ok());
        for i in 0..data.len() {
            assert!(decode(&data[..i]).is_err());
        }
        // Format, version, schema with rows, missing layout, invalid UTF-8,
        // rowid flag, empty layout, invalid operation and value tags.
        for (index, byte) in [
            (4, 2),
            (5, 0),
            (13, 1),
            (16, 1),
            (18, 255),
            (19, 2),
            (20, 0),
            (23, 3),
            (32, 5),
        ] {
            let mut bad = *data;
            bad[index] = byte;
            assert!(decode(&bad).is_err(), "offset {index}");
        }
        assert!(decode(&[data.as_slice(), &[0]].concat()).is_err());
        assert!(decode(&[&data[..15], &[0xff; 9]].concat()).is_err());
        // A table listed whole cannot also report individual changes.
        assert!(decode(&[&data[..14], b"\x01\x01T", &data[15..]].concat()).is_err());
        // Two columns with the same SQLite identifier would break row lookups.
        let duplicate = [&data[..20], b"\x02\x01K\x01k", &data[23..], &[0]].concat();
        assert!(decode(&duplicate).is_err());
    }
}
