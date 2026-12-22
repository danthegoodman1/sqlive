//! What SqLive knows about each table in the main database: columns,
//! affinities, collations, and how to address a row.

use crate::compare::{Affinity, Collation};
use crate::event::RowColumns;
use crate::read_set::is_rowid;
use rusqlite::Connection;
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, OnceLock};

/// The table that holds the database's version.
pub(crate) const META_TABLE: &str = "_sqlive_meta";

/// Maximum non-consecutive rowids read back in one `IN (...)` query.
pub(crate) const ROWID_BATCH: usize = 64;

#[derive(Debug)]
pub(crate) struct Column {
    pub name: String,
    /// False for a `VIRTUAL` generated column.
    pub stored: bool,
    pub affinity: Affinity,
    /// The built-in collation the column compares with by default, or `None`
    /// for a custom collation SqLive leaves unconstrained.
    pub collation: Option<Collation>,
}

/// The collation of a `WITHOUT ROWID` primary-key column: its built-in
/// sequence when known, plus its SQL name for read-back queries.
#[derive(Debug)]
pub(crate) struct KeyCollation {
    pub builtin: Collation,
    pub name: String,
}

#[derive(Debug)]
pub(crate) struct Table {
    pub name: Arc<str>,
    /// The table's position in its schema, which tells it apart from the
    /// schema's other tables.
    pub index: usize,
    /// Every column, in `cid` order.
    pub columns: Vec<Column>,
    /// Names of the stored columns: the layout of a [`crate::Row`].
    pub stored: Arc<RowColumns>,
    /// The `cid` of each stored column.
    pub stored_cids: Vec<usize>,
    /// The `cid`s of the primary key, in key order.
    pub pk: Vec<usize>,
    /// The collation each primary-key column compares with in the key,
    /// which `PRIMARY KEY (c COLLATE ...)` can set apart from the column's.
    pub pk_collations: Vec<KeyCollation>,
    pub without_rowid: bool,
    /// The preupdate hook gives a column's default in place of its value, so
    /// every change to the table counts as a change to all of it.
    pub misread_by_hook: bool,
    /// A name for the rowid that no column shadows.
    pub rowid_name: Option<&'static str>,
    /// Reads a row's stored columns by rowid or primary key.
    pub select_by_key: String,
    /// Reads the stored columns and rowid of the rows whose rowids fall in
    /// a range, in rowid order; empty for a `WITHOUT ROWID` table.
    pub select_range: String,
    /// Lazily constructed SQL that reads up to `ROWID_BATCH` non-consecutive
    /// rows by rowid in rowid order.
    select_batch: OnceLock<String>,
}

impl Table {
    /// Whether the name SQLite's authorizer gives a column can stand for
    /// something else: a `VIRTUAL` column named like the rowid, or a column
    /// whose name is empty, as it also reports a table read without columns.
    pub fn has_ambiguous_name(&self) -> bool {
        self.columns
            .iter()
            .any(|column| column.name.is_empty() || !column.stored && is_rowid(&column.name))
    }

    /// SQL that reads up to [`ROWID_BATCH`] rows by rowid in rowid order.
    pub fn select_batch_sql(&self) -> &str {
        self.select_batch.get_or_init(|| {
            let rowid = self.rowid_name.expect("rowid table");
            let list = self
                .stored.names
                .iter()
                .map(|c| quote(c))
                .collect::<Vec<_>>()
                .join(", ");
            let placeholders = (1..=ROWID_BATCH)
                .map(|i| format!("?{i}"))
                .collect::<Vec<_>>()
                .join(", ");
            format!(
                "SELECT {list}, {rowid} FROM main.{} WHERE {rowid} IN ({placeholders}) ORDER BY {rowid}",
                quote(&self.name)
            )
        })
    }
}

#[derive(Debug, Default)]
pub(crate) struct Schema {
    /// `PRAGMA schema_version` when loaded.
    pub version: i64,
    tables: BTreeMap<String, Arc<Table>>,
    by_index: Box<[Arc<Table>]>,
}

/// Quotes an identifier for SQL.
pub(crate) fn quote(ident: &str) -> String {
    format!("\"{}\"", ident.replace('"', "\"\""))
}

/// `name` in ASCII lowercase, borrowed when it already is.
pub(crate) fn lowercase(name: &str) -> Cow<'_, str> {
    if name.bytes().any(|b| b.is_ascii_uppercase()) {
        Cow::Owned(name.to_ascii_lowercase())
    } else {
        Cow::Borrowed(name)
    }
}

/// Orders names as their lowercase forms order.
pub(crate) fn cmp_ignoring_case(a: &str, b: &str) -> std::cmp::Ordering {
    a.bytes()
        .map(|b| b.to_ascii_lowercase())
        .cmp(b.bytes().map(|b| b.to_ascii_lowercase()))
}

impl Schema {
    pub fn table(&self, name: &str) -> Option<&Arc<Table>> {
        self.tables.get(lowercase(name).as_ref())
    }

    pub fn table_count(&self) -> usize {
        self.by_index.len()
    }

    pub fn table_by_index(&self, index: usize) -> &Arc<Table> {
        &self.by_index[index]
    }

    pub fn load(conn: &Connection) -> rusqlite::Result<Schema> {
        let version: i64 = conn.query_row("PRAGMA schema_version", [], |r| r.get(0))?;
        let mut list = conn.prepare(
            "SELECT name, wr, strict FROM pragma_table_list
             WHERE schema = 'main' AND type IN ('table', 'shadow')
               AND substr(name, 1, 7) <> 'sqlite_'
             ORDER BY name",
        )?;
        let names: Vec<(String, bool, bool)> = list
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
            .collect::<rusqlite::Result<_>>()?;
        let mut tables = BTreeMap::new();
        let mut by_index = Vec::with_capacity(names.len());
        let mut info = conn.prepare(
            // Without a schema, SQLite describes a temp table of the same name.
            "SELECT cid, name, type, pk, hidden FROM pragma_table_xinfo(?1, 'main') ORDER BY cid",
        )?;
        for (index, (name, without_rowid, strict)) in names.into_iter().enumerate() {
            let table = Arc::new(load_table(
                conn,
                &mut info,
                &name,
                index,
                without_rowid,
                strict,
            )?);
            tables.insert(name.to_ascii_lowercase(), table.clone());
            by_index.push(table);
        }
        Ok(Schema {
            version,
            tables,
            by_index: by_index.into_boxed_slice(),
        })
    }
}

fn load_table(
    conn: &Connection,
    info: &mut rusqlite::Statement<'_>,
    name: &str,
    index: usize,
    without_rowid: bool,
    strict: bool,
) -> rusqlite::Result<Table> {
    let rows: Vec<(usize, String, String, i64, i64)> = info
        .query_map([name], |r| {
            Ok((
                r.get::<_, i64>(0)? as usize,
                r.get(1)?,
                r.get(2)?,
                r.get(3)?,
                r.get(4)?,
            ))
        })?
        .collect::<rusqlite::Result<_>>()?;
    let mut columns = Vec::new();
    let mut pk = Vec::new();
    for (cid, column, declared, pk_position, hidden) in rows {
        if pk_position > 0 {
            pk.push((pk_position, cid));
        }
        let collation = conn
            .column_metadata(Some("main"), name, column.as_str())
            .ok()
            .and_then(|(_, collation, ..)| {
                collation.and_then(|c| Collation::from_name(&c.to_string_lossy()))
            });
        columns.push(Column {
            affinity: Affinity::from_declared(&declared, strict),
            collation,
            name: column,
            stored: hidden != 2,
        });
    }
    let (pk, pk_collations, misread_by_hook) = if without_rowid {
        primary_key(conn, name, columns.len())?
    } else {
        pk.sort_unstable();
        let pk = pk.into_iter().map(|(_, cid)| cid).collect();
        (pk, Vec::new(), false)
    };
    let stored_cids: Vec<usize> = (0..columns.len()).filter(|&i| columns[i].stored).collect();
    let stored: Box<[String]> = stored_cids
        .iter()
        .map(|&i| columns[i].name.clone())
        .collect();
    let rowid_name = if without_rowid {
        None
    } else {
        ["rowid", "_rowid_", "oid"]
            .into_iter()
            .find(|alias| !columns.iter().any(|c| c.name.eq_ignore_ascii_case(alias)))
    };
    let list = stored
        .iter()
        .map(|c| quote(c))
        .collect::<Vec<_>>()
        .join(", ");
    let condition = if without_rowid {
        pk.iter()
            .zip(&pk_collations)
            .enumerate()
            .map(|(i, (&cid, collation))| {
                format!(
                    "{} = ?{} COLLATE {}",
                    quote(&columns[cid].name),
                    i + 1,
                    quote(&collation.name)
                )
            })
            .collect::<Vec<_>>()
            .join(" AND ")
    } else {
        format!("{} = ?1", rowid_name.unwrap_or("rowid"))
    };
    let select_by_key = format!("SELECT {list} FROM main.{} WHERE {condition}", quote(name));
    let select_range = match rowid_name {
        Some(rowid) if !without_rowid => format!(
            "SELECT {list}, {rowid} FROM main.{} WHERE {rowid} BETWEEN ?1 AND ?2 ORDER BY {rowid}",
            quote(name)
        ),
        _ => String::new(),
    };
    Ok(Table {
        name: Arc::from(name),
        index,
        columns,
        stored: Arc::new(RowColumns::new(stored)),
        stored_cids,
        pk,
        pk_collations,
        without_rowid,
        misread_by_hook,
        rowid_name,
        select_by_key,
        select_range,
        select_batch: OnceLock::new(),
    })
}

/// The columns of a `WITHOUT ROWID` table's primary key, with the collation
/// of each, in key order, and whether the preupdate hook misreads a column.
/// A key can list one column again under another collation, and the table's
/// index stores it again. For a table of `columns` columns, the hook reads
/// only the first `columns + 1` stored fields.
fn primary_key(
    conn: &Connection,
    table: &str,
    columns: usize,
) -> rusqlite::Result<(Vec<usize>, Vec<KeyCollation>, bool)> {
    let index: String = conn.query_row(
        "SELECT name FROM pragma_index_list(?1, 'main') WHERE origin = 'pk'",
        [table],
        |r| r.get(0),
    )?;
    let (mut pk, mut collations) = (Vec::new(), Vec::new());
    let (mut found, mut misread) = (BTreeSet::new(), false);
    let mut fields =
        conn.prepare("SELECT cid, coll, key FROM pragma_index_xinfo(?1, 'main') ORDER BY seqno")?;
    let mut fields = fields.query([&index])?;
    let mut position = 0;
    while let Some(field) = fields.next()? {
        let cid = field.get::<_, i64>(0)? as usize;
        // The hook looks for a column where the index first stores it.
        misread |= found.insert(cid) && position > columns;
        position += 1;
        if field.get(2)? {
            let name: String = field.get(1)?;
            let builtin = Collation::from_name(&name).unwrap_or(Collation::Binary);
            pk.push(cid);
            collations.push(KeyCollation { builtin, name });
        }
    }
    Ok((pk, collations, misread))
}
