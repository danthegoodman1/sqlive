//! Commit events: what one successful `write` changed.

mod codec;

use rusqlite::types::Value;
use std::fmt;
use std::mem::size_of;
use std::sync::Arc;

/// A commit's position in the database's history. Each successful `write`
/// adds one; the first is 1.
pub type Version = u64;

/// The net row changes of one committed transaction.
#[derive(Clone, Debug, PartialEq)]
pub struct CommitEvent {
    pub version: Version,
    /// The transaction changed the schema, or ran `VACUUM`, which can
    /// renumber rowids. `changes` is then empty: reload what you hold.
    pub schema_changed: bool,
    /// One entry per changed row of each table outside `whole_tables`, in
    /// the order the transaction first touched each row.
    pub changes: Vec<RowChange>,
    /// Tables the transaction touched more rows of than
    /// [`crate::Options::table_changes`] allows, or whose rows SQLite reports
    /// wrong to its change hook, in name order. `changes` lists none of their
    /// rows: reload what you hold of each.
    pub whole_tables: Vec<String>,
}

impl CommitEvent {
    /// The memory the event holds, which the log's budget counts.
    pub(crate) fn bytes(&self) -> usize {
        let rows = |row: &Option<Row>| row.as_ref().map_or(0, Row::bytes);
        size_of::<CommitEvent>()
            + self.changes.capacity() * size_of::<RowChange>()
            + self
                .changes
                .iter()
                .map(|change| rows(&change.old) + rows(&change.new))
                .sum::<usize>()
            + self.whole_tables.capacity() * size_of::<String>()
            + self
                .whole_tables
                .iter()
                .map(String::capacity)
                .sum::<usize>()
    }
}

/// One row's net change within a transaction.
#[derive(Clone, Debug, PartialEq)]
pub struct RowChange {
    pub table: Arc<str>,
    pub op: Op,
    /// The row's rowid; `None` for a `WITHOUT ROWID` table, whose primary
    /// key identifies the row.
    pub rowid: Option<i64>,
    /// The row before the transaction; `None` for an insert.
    pub old: Option<Row>,
    /// The row after the transaction; `None` for a delete.
    pub new: Option<Row>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Op {
    Insert,
    Update,
    Delete,
}

/// One layout shared by the old and new rows of a table. For wide
/// tables, keep a permutation for binary search without moving values.
#[derive(Debug, PartialEq)]
pub(crate) struct RowColumns {
    pub names: Box<[String]>,
    ordered: Box<[usize]>,
}

impl RowColumns {
    pub fn new(names: Box<[String]>) -> Self {
        let mut ordered = if names.len() > 16 {
            (0..names.len()).collect::<Vec<_>>()
        } else {
            Vec::new()
        };
        ordered.sort_unstable_by(|&a, &b| crate::schema::cmp_ignoring_case(&names[a], &names[b]));
        Self {
            names,
            ordered: ordered.into_boxed_slice(),
        }
    }
}

/// A row's stored columns, in table order. `VIRTUAL` generated columns are
/// left out, since SQLite computes them on read.
#[derive(Clone, PartialEq)]
pub struct Row {
    columns: Arc<RowColumns>,
    values: Vec<Value>,
}

impl Row {
    pub(crate) fn new(columns: Arc<RowColumns>, values: Vec<Value>) -> Row {
        debug_assert_eq!(columns.names.len(), values.len());
        Row { columns, values }
    }

    pub fn columns(&self) -> &[String] {
        &self.columns.names
    }

    pub fn values(&self) -> &[Value] {
        &self.values
    }

    /// The value of a column, matched without regard to ASCII case, as SQL
    /// identifiers are.
    pub fn get(&self, column: &str) -> Option<&Value> {
        self.index_from(column, &mut 0).map(|i| &self.values[i])
    }

    /// A read set visits column names in sorted order. Try the next
    /// name first so a wide projection can walk the layout in one pass.
    pub(crate) fn index_from(&self, column: &str, next: &mut usize) -> Option<usize> {
        let order = &self.columns.ordered;
        if order.is_empty() {
            return self
                .columns()
                .iter()
                .position(|c| c.eq_ignore_ascii_case(column));
        }
        if let Some(&i) = order.get(*next)
            && self.columns.names[i].eq_ignore_ascii_case(column)
        {
            *next += 1;
            return Some(i);
        }
        let i = order
            .binary_search_by(|&i| crate::schema::cmp_ignoring_case(&self.columns.names[i], column))
            .ok()?;
        *next = i + 1;
        Some(order[i])
    }

    pub(crate) fn shares_layout(&self, other: &Row) -> bool {
        Arc::ptr_eq(&self.columns, &other.columns)
    }

    /// The memory the row's values hold. Every row of a table shares its
    /// column names.
    fn bytes(&self) -> usize {
        self.values.capacity() * size_of::<Value>()
            + self
                .values
                .iter()
                .map(|value| match value {
                    Value::Text(text) => text.capacity(),
                    Value::Blob(blob) => blob.capacity(),
                    _ => 0,
                })
                .sum::<usize>()
    }
}

/// A value displayed as a SQL literal.
pub(crate) struct Sql<'a>(pub &'a Value);

impl fmt::Display for Sql<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        literal(self.0, f)
    }
}

/// Writes a value as a SQL literal.
fn literal(value: &Value, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match value {
        Value::Null => f.write_str("NULL"),
        Value::Integer(i) => write!(f, "{i}"),
        Value::Real(r) => write!(f, "{r:?}"),
        Value::Text(t) => write!(f, "'{}'", t.replace('\'', "''")),
        Value::Blob(b) => {
            f.write_str("x'")?;
            for byte in b {
                write!(f, "{byte:02x}")?;
            }
            f.write_str("'")
        }
    }
}

impl fmt::Debug for Row {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("{")?;
        for (i, (column, value)) in self.columns().iter().zip(&self.values).enumerate() {
            if i > 0 {
                f.write_str(", ")?;
            }
            write!(f, "{column}: ")?;
            literal(value, f)?;
        }
        f.write_str("}")
    }
}
