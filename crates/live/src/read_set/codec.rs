//! Read sets use the same encoding for values and lengths as commit events.

use super::{ColumnsRead, ReadSet, TableRead, Tables};
use crate::codec::{Decoder, Encoder};
use crate::{Collation, Condition, Constraint, Error, Filter, Range, Result, Value};
use std::sync::Arc;

/// Ends in the format version. Raise it when the layout changes, and when a
/// fix makes read sets record more: a set saved before the fix may miss a
/// table, so its owner must run the query again.
const HEADER: &[u8] = b"SQLR\x02";

impl ReadSet {
    /// Encodes this read set, including its snapshot version and bound values.
    /// The bytes contain neither the query's rows nor a history of commits.
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = Encoder::new(HEADER);
        out.0.extend_from_slice(&self.version.to_le_bytes());
        out.0.push(self.every_commit.into());
        let tables = self.tables.as_slice();
        out.len(tables.len());
        for table in tables {
            out.table(table);
        }
        out.finish()
    }

    /// Restores a read set saved by [`Self::to_bytes`]. Returns
    /// [`Error::InvalidReadSet`] on invalid bytes or an unknown format version.
    ///
    /// Only reuse bytes from a trusted source for the same database and query.
    /// Follow every intervening commit or re-query if any are missing.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        Decoder::new(bytes, HEADER)
            .and_then(|mut decoder| decoder.read_set())
            .ok_or(Error::InvalidReadSet)
    }
}

impl Encoder {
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
}

impl<'a> Decoder<'a> {
    fn column(&mut self) -> Option<&'a str> {
        let name = self.text()?;
        (!name.bytes().any(|b| b.is_ascii_uppercase() || b == 0)).then_some(name)
    }

    fn read_set(&mut self) -> Option<ReadSet> {
        let version = u64::from_le_bytes(self.take()?);
        let every_commit = self.flag()?;
        let mut tables = self.list(Self::table)?;
        // ReadSet::table binary-searches by the folded name.
        if !self.done() || !tables.is_sorted_by(|a, b| a.columns.key < b.columns.key) {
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
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_malformed_payloads_even_with_a_valid_checksum() {
        // Version 1, every_commit false, one table "t", no columns or filter.
        let data = b"SQLR\x02\x01\0\0\0\0\0\0\0\0\x01\x01t\0\0\0\0";
        let decode = |bytes: &[u8]| ReadSet::from_bytes(&Encoder(bytes.to_vec()).finish());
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
