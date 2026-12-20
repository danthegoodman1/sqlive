//! The Rust and Node bindings share this format. Tags are explicit so
//! reordering a Rust enum or changing an in-memory optimization is harmless.
//! V1 uses little-endian numbers. Counts and byte lengths below 255 take one
//! byte, larger ones use 255 followed by a u64. Strings are UTF-8.

use super::{ColumnsRead, ReadSet, TableRead, Tables};
use crate::{Collation, Condition, Constraint, Error, Filter, Range, Result, Value};
use std::sync::Arc;

const HEADER: &[u8] = b"SQLR\x01";
// Catch accidental damage even when a changed byte is still a valid bound.
const CHECKSUM: usize = 8;

impl ReadSet {
    /// Encodes this read set, including its snapshot version and bound values.
    /// The bytes contain neither the query's rows nor a history of commits.
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = Encoder(Vec::with_capacity(128));
        out.0.extend_from_slice(HEADER);
        out.0.extend_from_slice(&self.version.to_le_bytes());
        out.0.push(self.every_commit.into());
        let tables = self.tables.as_slice();
        out.len(tables.len());
        for table in tables {
            out.table(table);
        }
        let hash = blake3::hash(&out.0);
        out.0.extend_from_slice(&hash.as_bytes()[..CHECKSUM]);
        out.0
    }

    /// Restores a read set saved by [`Self::to_bytes`]. Returns
    /// [`Error::InvalidReadSet`] on invalid bytes or an unknown format version.
    ///
    /// Only reuse bytes from a trusted source for the same database and query.
    /// Follow every intervening commit or re-query if any are missing.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        let (data, checksum) = bytes
            .split_last_chunk::<CHECKSUM>()
            .ok_or(Error::InvalidReadSet)?;
        let payload = data.strip_prefix(HEADER).ok_or(Error::InvalidReadSet)?;
        if &blake3::hash(data).as_bytes()[..CHECKSUM] != checksum {
            return Err(Error::InvalidReadSet);
        }
        Decoder(payload).read_set().ok_or(Error::InvalidReadSet)
    }
}

struct Encoder(Vec<u8>);

impl Encoder {
    fn len(&mut self, n: usize) {
        if n < 255 {
            self.0.push(n as u8);
        } else {
            self.0.push(255);
            self.0.extend_from_slice(&(n as u64).to_le_bytes());
        }
    }

    fn bytes(&mut self, bytes: &[u8]) {
        self.len(bytes.len());
        self.0.extend_from_slice(bytes);
    }

    fn table(&mut self, table: &TableRead) {
        let columns = &table.columns;
        self.bytes(columns.name.as_bytes());
        self.0.push(columns.every_column.into());
        self.0.push(columns.every_row.into());
        self.len(columns.columns.len());
        for name in &columns.columns {
            self.bytes(name.as_bytes());
        }
        // Zero conjunctions means all rows, one is the inline filter.
        let groups = table.filter.conjunctions().unwrap_or_default();
        self.len(groups.len());
        for group in groups {
            self.len(group.constraints.len());
            for term in &group.constraints {
                self.bytes(term.column.as_bytes());
                self.0.push(match term.collation {
                    Collation::Binary => 0,
                    Collation::NoCase => 1,
                    Collation::Rtrim => 2,
                });
                self.condition(&term.condition);
            }
        }
    }

    fn condition(&mut self, condition: &Condition) {
        match condition {
            Condition::Eq(v) => {
                self.0.push(0);
                self.value(v);
            }
            Condition::OneOf(values) => {
                self.0.push(1);
                self.len(values.len());
                for v in values {
                    self.value(v);
                }
            }
            Condition::Is(v) => {
                self.0.push(2);
                self.value(v);
            }
            Condition::Range(range) => {
                self.0.push(3);
                for bound in [&range.low, &range.high] {
                    if let Some((v, inclusive)) = bound {
                        self.0.push(if *inclusive { 2 } else { 1 });
                        self.value(v);
                    } else {
                        self.0.push(0);
                    }
                }
            }
            Condition::IsNull => self.0.push(4),
            Condition::NotNull => self.0.push(5),
            Condition::Never => self.0.push(6),
            Condition::Window {
                boundary,
                descending,
                nulls_first,
            } => {
                self.0.push(7);
                self.value(boundary);
                self.0.push((*descending).into());
                self.0.push((*nulls_first).into());
            }
        }
    }

    fn value(&mut self, value: &Value) {
        match value {
            Value::Null => self.0.push(0),
            Value::Integer(i) => {
                self.0.push(1);
                self.0.extend_from_slice(&i.to_le_bytes());
            }
            Value::Real(r) => {
                self.0.push(2);
                self.0.extend_from_slice(&r.to_le_bytes());
            }
            Value::Text(text) => {
                self.0.push(3);
                self.bytes(text.as_bytes());
            }
            Value::Blob(bytes) => {
                self.0.push(4);
                self.bytes(bytes);
            }
        }
    }
}

struct Decoder<'a>(&'a [u8]);

impl<'a> Decoder<'a> {
    fn take<const N: usize>(&mut self) -> Option<[u8; N]> {
        let (head, rest) = self.0.split_first_chunk()?;
        self.0 = rest;
        Some(*head)
    }

    fn byte(&mut self) -> Option<u8> {
        Some(self.take::<1>()?[0])
    }

    fn flag(&mut self) -> Option<bool> {
        match self.byte()? {
            0 => Some(false),
            1 => Some(true),
            _ => None,
        }
    }

    fn len(&mut self) -> Option<usize> {
        match self.byte()? {
            255 => usize::try_from(u64::from_le_bytes(self.take()?))
                .ok()
                .filter(|&n| n >= 255),
            n => Some(n.into()),
        }
    }

    fn bytes(&mut self) -> Option<&'a [u8]> {
        let len = self.len()?;
        let (bytes, rest) = self.0.split_at_checked(len)?;
        self.0 = rest;
        Some(bytes)
    }

    fn text(&mut self) -> Option<&'a str> {
        std::str::from_utf8(self.bytes()?).ok()
    }

    fn column(&mut self) -> Option<&'a str> {
        let name = self.text()?;
        (!name.bytes().any(|b| b.is_ascii_uppercase() || b == 0)).then_some(name)
    }

    fn list<T>(&mut self, mut item: impl FnMut(&mut Self) -> Option<T>) -> Option<Vec<T>> {
        // Each item uses at least one byte. Grow only as items decode so a
        // bogus count cannot drive a large allocation.
        let count = self.len()?;
        if count > self.0.len() {
            return None;
        }
        let mut items = Vec::new();
        for _ in 0..count {
            items.push(item(self)?);
        }
        Some(items)
    }

    fn read_set(&mut self) -> Option<ReadSet> {
        let version = u64::from_le_bytes(self.take()?);
        let every_commit = self.flag()?;
        let mut tables = self.list(Self::table)?;
        // ReadSet::table binary-searches by the folded name.
        if !self.0.is_empty() || !tables.is_sorted_by(|a, b| a.columns.key < b.columns.key) {
            return None;
        }
        let tables = match tables.len() {
            0 => Tables::Empty,
            1 => Tables::One(tables.pop()?),
            _ => Tables::Many(tables.into_boxed_slice()),
        };
        let set = ReadSet::new(version, tables, every_commit);
        (set.every_commit == every_commit).then_some(set)
    }

    fn table(&mut self) -> Option<TableRead> {
        let name = self.text()?;
        let every_column = self.flag()?;
        let every_row = self.flag()?;
        let columns = self.list(|d| Some(d.column()?.to_owned()))?;
        if name.contains('\0') || !columns.is_sorted_by(|a, b| a < b) {
            return None;
        }
        let groups = self.list(|d| d.list(Self::constraint).filter(|group| !group.is_empty()))?;
        if every_row && (!every_column || !groups.is_empty()) {
            return None;
        }
        let columns = Arc::new(ColumnsRead {
            key: Arc::from(name.to_ascii_lowercase()),
            name: name.to_owned(),
            columns: columns.into_boxed_slice(),
            every_column,
            every_row,
        });
        Some(TableRead::new(columns, Filter::any_of(groups)))
    }

    fn constraint(&mut self) -> Option<Constraint> {
        let column = Arc::from(self.column()?);
        let collation = match self.byte()? {
            0 => Collation::Binary,
            1 => Collation::NoCase,
            2 => Collation::Rtrim,
            _ => return None,
        };
        let condition = match self.byte()? {
            0 => Condition::Eq(self.non_null()?),
            1 => {
                let values = self.list(Self::non_null)?;
                if values.len() < 2 {
                    return None;
                }
                Condition::OneOf(values.into_boxed_slice())
            }
            2 => Condition::Is(self.value()?),
            3 => {
                let low = self.bound()?;
                let high = self.bound()?;
                if low.is_none() && high.is_none() {
                    return None;
                }
                Condition::Range(Box::new(Range { low, high }))
            }
            4 => Condition::IsNull,
            5 => Condition::NotNull,
            6 => Condition::Never,
            7 => Condition::Window {
                boundary: self.value()?,
                descending: self.flag()?,
                nulls_first: self.flag()?,
            },
            _ => return None,
        };
        Some(Constraint {
            column,
            collation,
            condition,
        })
    }

    fn bound(&mut self) -> Option<Option<(Value, bool)>> {
        match self.byte()? {
            0 => Some(None),
            tag @ 1..=2 => Some(Some((self.non_null()?, tag == 2))),
            _ => None,
        }
    }

    fn non_null(&mut self) -> Option<Value> {
        self.value().filter(|v| !matches!(v, Value::Null))
    }

    fn value(&mut self) -> Option<Value> {
        Some(match self.byte()? {
            0 => Value::Null,
            1 => Value::Integer(i64::from_le_bytes(self.take()?)),
            2 => {
                let real = f64::from_le_bytes(self.take()?);
                if real.is_nan() {
                    return None;
                }
                Value::Real(real)
            }
            3 => Value::Text(self.text()?.to_owned()),
            4 => Value::Blob(self.bytes()?.to_vec()),
            _ => return None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_malformed_payloads_even_with_a_valid_checksum() {
        // Version 1, every_commit false, one table "t", no columns or filter.
        let data = b"SQLR\x01\x01\0\0\0\0\0\0\0\0\x01\x01t\0\0\0\0";
        let decode = |bytes: &[u8]| {
            let hash = blake3::hash(bytes);
            ReadSet::from_bytes(&[bytes, &hash.as_bytes()[..CHECKSUM]].concat())
        };
        assert!(decode(data).is_ok());
        for i in 0..data.len() {
            assert!(decode(&data[..i]).is_err());
        }
        for index in [4, 13, 16] {
            // format, flag, UTF-8
            let mut bad = data.to_vec();
            bad[index] = 0xff;
            assert!(decode(&bad).is_err());
        }
        assert!(decode(&[data.as_slice(), &[0]].concat()).is_err());
        // A count larger than the input must not result in a large allocation.
        assert!(decode(&[&data[..14], &[0xff; 9]].concat()).is_err());
        // Duplicate table keys after ASCII folding would break binary search.
        let duplicate = [&data[..14], b"\x02\x01T\0\0\0\0", &data[15..]].concat();
        assert!(decode(&duplicate).is_err());
    }
}
