//! Random schemas: rowid tables with and without `INTEGER PRIMARY KEY`,
//! composite keys, `WITHOUT ROWID` and `STRICT` tables, generated columns,
//! declared affinities and collations, unique constraints, foreign keys with
//! cascades, triggers, indexes, views, and full-text tables.

use crate::prng::Prng;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TableKind {
    /// A rowid table with no declared key.
    Rowid,
    /// `id INTEGER PRIMARY KEY`, an alias for the rowid.
    IntegerKey,
    /// A rowid table with a composite `PRIMARY KEY`.
    CompositeKey,
    WithoutRowid,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Generated {
    No,
    Virtual,
    Stored,
}

#[derive(Clone, Debug)]
pub struct ColumnSpec {
    pub name: String,
    /// The declared type, possibly empty.
    pub declared: &'static str,
    pub collation: Option<&'static str>,
    pub generated: Generated,
    pub not_null: bool,
    /// Holds the parent's `id` when set.
    pub references: Option<usize>,
}

#[derive(Clone, Debug)]
pub struct TableSpec {
    pub name: String,
    pub kind: TableKind,
    pub strict: bool,
    pub columns: Vec<ColumnSpec>,
    /// Indexes into `columns`.
    pub key: Vec<usize>,
    /// A collation for each key column in `PRIMARY KEY (...)`, which can
    /// differ from the column's own.
    pub key_collations: Vec<Option<&'static str>>,
    pub unique: Option<usize>,
}

impl TableSpec {
    pub fn has_rowid(&self) -> bool {
        self.kind != TableKind::WithoutRowid
    }

    /// Columns a statement may write: every column except generated ones.
    pub fn writable(&self) -> Vec<usize> {
        (0..self.columns.len())
            .filter(|&i| self.columns[i].generated == Generated::No)
            .collect()
    }

    pub fn ddl(&self) -> String {
        let mut parts = Vec::new();
        for (i, column) in self.columns.iter().enumerate() {
            let mut part = column.name.clone();
            if !column.declared.is_empty() {
                part.push(' ');
                part.push_str(column.declared);
            }
            if self.kind == TableKind::IntegerKey && i == 0 {
                part.push_str(" PRIMARY KEY");
            }
            if column.not_null {
                part.push_str(" NOT NULL");
            }
            if let Some(collation) = column.collation {
                part.push_str(" COLLATE ");
                part.push_str(collation);
            }
            if self.unique == Some(i) {
                part.push_str(" UNIQUE");
            }
            match column.generated {
                Generated::No => {}
                Generated::Virtual => part.push_str(&format!(
                    " GENERATED ALWAYS AS ({}) VIRTUAL",
                    self.expression(i)
                )),
                Generated::Stored => part.push_str(&format!(
                    " GENERATED ALWAYS AS ({}) STORED",
                    self.expression(i)
                )),
            }
            if let Some(parent) = column.references {
                part.push_str(&format!(" REFERENCES t{parent} (id) ON DELETE CASCADE"));
            }
            parts.push(part);
        }
        if matches!(self.kind, TableKind::CompositeKey | TableKind::WithoutRowid) {
            let key: Vec<String> = self
                .key
                .iter()
                .zip(&self.key_collations)
                .map(|(&i, collation)| match collation {
                    Some(collation) => format!("{} COLLATE {collation}", self.columns[i].name),
                    None => self.columns[i].name.clone(),
                })
                .collect();
            parts.push(format!("PRIMARY KEY ({})", key.join(", ")));
        }
        let mut options = Vec::new();
        if self.kind == TableKind::WithoutRowid {
            options.push("WITHOUT ROWID");
        }
        if self.strict {
            options.push("STRICT");
        }
        format!(
            "CREATE TABLE {} ({}) {};",
            self.name,
            parts.join(", "),
            options.join(", ")
        )
    }

    /// A generated column's expression, over the first plain column.
    fn expression(&self, i: usize) -> String {
        let base = &self.columns[self.writable()[0]].name;
        if i.is_multiple_of(2) {
            format!("coalesce({base}, '') || '!'")
        } else {
            format!("length({base})")
        }
    }
}

#[derive(Clone, Debug)]
pub struct SchemaSpec {
    pub tables: Vec<TableSpec>,
    /// Indexes and triggers.
    pub extra: Vec<String>,
    /// `CREATE VIEW` statements; view `i` is named `v{i}`.
    pub views: Vec<String>,
    /// Views that join by column name; view `i` is named `j{i}`.
    pub join_views: Vec<String>,
    /// The full-text tables, in the schemas that have them.
    pub full_text: Option<FullText>,
    /// Whether the schema has `boxes`, an R-Tree.
    pub boxes: bool,
}

/// Full-text tables, which keep their rows in shadow tables or read them
/// from elsewhere:
/// - `docs`, an FTS5 table with the column `c0`;
/// - `words`, the vocabulary of `docs`, which has no shadow tables;
/// - `words_log`, an FTS5 table whose shadow tables' names start with the
///   name of `words`;
/// - `mirror`, an FTS5 table that reads its rows from the view `shown`.
#[derive(Clone, Debug)]
pub struct FullText {
    /// The rowid table `shown` selects from, if the schema has one.
    pub mirrored: Option<String>,
}

impl FullText {
    fn ddl(&self) -> String {
        let mut ddl = String::from(
            "CREATE VIRTUAL TABLE docs USING fts5 (c0);\n\
             CREATE VIRTUAL TABLE words USING fts5vocab (docs, row);\n\
             CREATE VIRTUAL TABLE words_log USING fts5 (c0);",
        );
        if let Some(table) = &self.mirrored {
            ddl.push_str(&format!(
                "\nCREATE VIEW shown AS SELECT rowid AS id, c0 FROM {table};\n\
                 CREATE VIRTUAL TABLE mirror USING fts5 (c0, content = 'shown', content_rowid = 'id');"
            ));
        }
        ddl
    }
}

/// Full-text tables for three schemas in ten.
pub fn full_text(prng: &mut Prng, tables: &[TableSpec]) -> Option<FullText> {
    if !prng.chance(0.3) {
        return None;
    }
    let with_rowid: Vec<&TableSpec> = tables.iter().filter(|t| t.has_rowid()).collect();
    Some(FullText {
        mirrored: (!with_rowid.is_empty()).then(|| prng.pick(&with_rowid).name.clone()),
    })
}

impl SchemaSpec {
    pub fn ddl(&self) -> String {
        let mut ddl: Vec<String> = self.tables.iter().map(TableSpec::ddl).collect();
        ddl.extend(self.extra.iter().cloned());
        ddl.extend(self.views.iter().cloned());
        ddl.extend(self.join_views.iter().cloned());
        ddl.extend(self.full_text.as_ref().map(FullText::ddl));
        if self.boxes {
            ddl.push("CREATE VIRTUAL TABLE boxes USING rtree (id, low, high);".to_owned());
        }
        ddl.join("\n")
    }
}

const TYPES: [&str; 6] = ["INTEGER", "TEXT", "REAL", "NUMERIC", "BLOB", ""];
const STRICT_TYPES: [&str; 5] = ["INTEGER", "TEXT", "REAL", "BLOB", "ANY"];

pub fn generate(prng: &mut Prng) -> SchemaSpec {
    let count = prng.range(1..=4) as usize;
    let mut tables: Vec<TableSpec> = Vec::new();
    for t in 0..count {
        let kind = *prng.pick(&[
            TableKind::Rowid,
            TableKind::IntegerKey,
            TableKind::IntegerKey,
            TableKind::CompositeKey,
            TableKind::WithoutRowid,
        ]);
        let strict = prng.chance(0.25);
        let mut columns = Vec::new();
        if kind == TableKind::IntegerKey {
            columns.push(ColumnSpec {
                name: "id".into(),
                declared: "INTEGER",
                collation: None,
                generated: Generated::No,
                not_null: false,
                references: None,
            });
        }
        for c in 0..prng.range(2..=4) {
            let declared = if strict {
                *prng.pick(&STRICT_TYPES)
            } else {
                *prng.pick(&TYPES)
            };
            let collation = if matches!(declared, "TEXT" | "" | "ANY") && prng.chance(0.5) {
                Some(*prng.pick(&["NOCASE", "RTRIM", "BINARY"]))
            } else {
                None
            };
            columns.push(ColumnSpec {
                name: format!("c{c}"),
                declared,
                collation,
                generated: Generated::No,
                not_null: false,
                references: None,
            });
        }
        // A foreign key to an earlier table with an integer key.
        let parents: Vec<usize> = (0..t)
            .filter(|&p| tables[p].kind == TableKind::IntegerKey)
            .collect();
        if !parents.is_empty() && prng.chance(0.5) {
            columns.push(ColumnSpec {
                name: "parent".into(),
                declared: "INTEGER",
                collation: None,
                generated: Generated::No,
                not_null: false,
                references: Some(*prng.pick(&parents)),
            });
        }
        let first_plain = usize::from(kind == TableKind::IntegerKey);
        let key = match kind {
            TableKind::CompositeKey | TableKind::WithoutRowid => {
                let width = prng.range(1..=2) as usize;
                (first_plain..first_plain + width).collect()
            }
            TableKind::IntegerKey => vec![0],
            TableKind::Rowid => Vec::new(),
        };
        if kind == TableKind::WithoutRowid {
            for &k in &key {
                columns[k].not_null = true;
            }
        }
        let generated_type = if strict { "ANY" } else { "" };
        if prng.chance(0.3) {
            let n = columns.len();
            columns.push(ColumnSpec {
                name: format!("g{n}"),
                declared: generated_type,
                collation: None,
                generated: Generated::Virtual,
                not_null: false,
                references: None,
            });
        }
        if prng.chance(0.3) {
            let n = columns.len();
            columns.push(ColumnSpec {
                name: format!("s{n}"),
                declared: generated_type,
                collation: None,
                generated: Generated::Stored,
                not_null: false,
                references: None,
            });
        }
        let key_collations = key
            .iter()
            .map(|_| {
                prng.chance(0.3)
                    .then(|| *prng.pick(&["NOCASE", "BINARY", "RTRIM"]))
            })
            .collect();
        let candidates: Vec<usize> = (first_plain..columns.len())
            .filter(|&i| {
                columns[i].generated == Generated::No
                    && !key.contains(&i)
                    && columns[i].references.is_none()
            })
            .collect();
        let unique = (!candidates.is_empty() && prng.chance(0.4)).then(|| *prng.pick(&candidates));
        tables.push(TableSpec {
            name: format!("t{t}"),
            kind,
            strict,
            columns,
            key,
            key_collations,
            unique,
        });
    }
    let mut extra = Vec::new();
    for (t, table) in tables.iter().enumerate() {
        if prng.chance(0.5) {
            let column = &table.columns[*prng.pick(&table.writable())].name;
            extra.push(format!(
                "CREATE INDEX t{t}_{column} ON {} ({column});",
                table.name
            ));
        }
    }
    // A trigger copying inserts into a rowid table, and one cascading deletes.
    if tables.len() >= 2 && prng.chance(0.5) {
        let source = prng.index(tables.len());
        let target = (source + 1) % tables.len();
        if tables[target].has_rowid() {
            let from = &tables[source].columns[tables[source].writable()[0]].name;
            let to = &tables[target].columns
                [*tables[target].writable().last().expect("a writable column")]
            .name;
            extra.push(format!(
                "CREATE TRIGGER copy_{source} AFTER INSERT ON t{source} BEGIN \
                 INSERT OR IGNORE INTO t{target} ({to}) VALUES (new.{from}); END;"
            ));
        }
    }
    if tables.len() >= 2 && prng.chance(0.4) {
        let source = prng.index(tables.len());
        let target = (source + 1) % tables.len();
        let from = &tables[source].columns[tables[source].writable()[0]].name;
        let to = &tables[target].columns[tables[target].writable()[0]].name;
        extra.push(format!(
            "CREATE TRIGGER purge_{source} AFTER DELETE ON t{source} BEGIN \
             DELETE FROM t{target} WHERE {to} = old.{from}; END;"
        ));
    }
    let views = (0..prng.below(3)).map(|v| view(prng, &tables, v)).collect();
    SchemaSpec {
        tables,
        extra,
        views,
        join_views: Vec::new(),
        full_text: None,
        boxes: false,
    }
}

/// In half the schemas, names each `VIRTUAL` column like the rowid. Queries
/// and dumps call the rowid `rowid`, so the column takes another of its names.
pub fn name_like_rowid(prng: &mut Prng, schema: &mut SchemaSpec) {
    if prng.chance(0.5) {
        return;
    }
    let name = *prng.pick(&["oid", "_rowid_"]);
    // A table has at most one virtual column, named `g{n}`.
    let columns = schema.tables.iter_mut().flat_map(|t| &mut t.columns);
    for column in columns.filter(|c| c.generated == Generated::Virtual) {
        let old = std::mem::replace(&mut column.name, name.to_owned());
        for view in &mut schema.views {
            *view = view.replace(&old, name);
        }
    }
}

/// In one schema in five, gives each column `c2` an empty name.
pub fn empty_name(prng: &mut Prng, schema: &mut SchemaSpec) {
    if !prng.chance(0.2) {
        return;
    }
    for column in schema.tables.iter_mut().flat_map(|t| &mut t.columns) {
        if column.name == "c2" {
            column.name = "[]".to_owned();
        }
    }
    // Index names hold the column's name too, after an underscore.
    for sql in schema.extra.iter_mut().chain(&mut schema.views) {
        *sql = sql.replace("_c2", "_unnamed").replace("c2", "[]");
    }
}

/// Lists the first key column of one `WITHOUT ROWID` table in four again,
/// under one or both of the other collations. With both, the stored rows
/// usually hold more fields than the preupdate hook reads.
pub fn repeat_key_columns(prng: &mut Prng, schema: &mut SchemaSpec) {
    for table in &mut schema.tables {
        if table.kind == TableKind::WithoutRowid && prng.chance(0.25) {
            let first = table.key[0];
            let collation = table.key_collations[0]
                .or(table.columns[first].collation)
                .unwrap_or("BINARY");
            let others = ["NOCASE", "BINARY", "RTRIM"].map(|c| (c != collation).then_some(c));
            let others: Vec<&'static str> = others.into_iter().flatten().collect();
            let kept = if prng.chance(0.5) {
                others
            } else {
                vec![*prng.pick(&others)]
            };
            for collation in kept {
                table.key.push(first);
                table.key_collations.push(Some(collation));
            }
        }
    }
}

/// Views that join two tables by column name, with `USING` or `NATURAL`.
/// Every table has the columns `c0` and `c1`.
pub fn join_views(prng: &mut Prng, tables: &[TableSpec]) -> Vec<String> {
    (0..prng.below(3))
        .map(|v| {
            let table = &tables[prng.index(tables.len())];
            let other = &tables[prng.index(tables.len())];
            let kind = *prng.pick(&["JOIN", "LEFT JOIN"]);
            let left = &table.columns[prng.index(table.columns.len())].name;
            let right = &other.columns[prng.index(other.columns.len())].name;
            let body = match prng.below(3) {
                0 => format!(
                    "SELECT a.{left} AS x, b.{right} AS y FROM {} AS a {kind} {} AS b USING (c0)",
                    table.name, other.name
                ),
                1 => format!(
                    "SELECT a.{left} AS x, count(*) AS n FROM {} AS a NATURAL {kind} {} AS b GROUP BY a.{left}",
                    table.name, other.name
                ),
                _ => format!(
                    "SELECT c1, count(b.{right}) AS n FROM {} AS a {kind} {} AS b USING (c1) GROUP BY c1",
                    table.name, other.name
                ),
            };
            format!("CREATE VIEW j{v} AS {body};")
        })
        .collect()
}

/// A view: a filter, a left join, or a grouped count.
fn view(prng: &mut Prng, tables: &[TableSpec], v: u64) -> String {
    let table = &tables[prng.index(tables.len())];
    let column = &table.columns[prng.index(table.columns.len())].name;
    let body = match prng.below(3) {
        0 => format!("SELECT * FROM {} WHERE {column} IS NOT NULL", table.name),
        1 => {
            let other = &tables[prng.index(tables.len())];
            let right = &other.columns[prng.index(other.columns.len())].name;
            format!(
                "SELECT a.{column} AS x, b.{right} AS y FROM {} AS a LEFT JOIN {} AS b ON a.{column} = b.{right}",
                table.name, other.name
            )
        }
        _ => format!(
            "SELECT {column}, count(*) AS n FROM {} GROUP BY {column}",
            table.name
        ),
    };
    format!("CREATE VIEW v{v} AS {body};")
}
