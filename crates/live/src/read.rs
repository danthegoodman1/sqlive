//! Queries on read-only connections, each inside a snapshot whose version
//! the read set records.

use crate::capture::owned;
use crate::constraints::{
    self, Analysis, AnalyzedTables, Condition, Constraint, Filter, Parameters, Plan,
};
use crate::db::{LiveDb, open_connection};
use crate::deps::{self, Slot};
use crate::error::{Error, Result};
use crate::event::Version;
use crate::hash::{HashHeader, ResultHash, RowHasher};
use crate::params::{ParamValues, QueryParams};
use crate::read_set::{ColumnsRead, ReadSet, TableRead, Tables};
use crate::schema::Schema;
use rusqlite::types::Value;
use rusqlite::{Connection, Statement};
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::ptr::NonNull;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

/// A query's rows, the version of the snapshot it read, what the rows
/// depend on, and a hash of the rows.
#[derive(Clone, Debug)]
pub struct QueryResult<T> {
    /// Empty when the result is `unchanged`.
    pub rows: Vec<T>,
    pub version: Version,
    pub read_set: ReadSet,
    pub hash: ResultHash,
    /// Set by `rerun` when the rows hash the same as the previous result's.
    pub unchanged: bool,
}

/// Distinct query texts whose reads and statements a reader remembers.
const CACHED_QUERIES: usize = 256;

pub(crate) struct Reader {
    /// The connection, allocated by `Box::leak` so its address stays put
    /// while `internal` and `cache` statements borrow it. `Drop` drops all
    /// statements before freeing `conn`.
    conn: NonNull<Connection>,
    slot: Slot,
    /// The schema cookie `schema`, `views_joined_by_name` and `cache`
    /// were loaded under.
    cookie: i64,
    schema: Arc<Schema>,
    /// Lowercase names of the views that join tables by column name.
    views_joined_by_name: BTreeSet<String>,
    /// Prepared statements used by every snapshot lifecycle (`BEGIN`,
    /// `ROLLBACK`, `_sqlive_meta` version, and `PRAGMA schema_version`).
    internal: Option<InternalStatements>,
    /// What each query text reads, plus its prepared statement under `cookie`,
    /// evicted LRU when reaching `CACHED_QUERIES`. rusqlite's own cache clears
    /// a statement's bindings when it takes the statement back, and SQLite
    /// then prepares the statement again if planning looked at any
    /// parameter's value; binding a parameter prepares it again only if
    /// planning looked at that one.
    cache: RefCell<QueryCache>,
    /// The buffer each result's hash gathers its bytes in.
    hash_buffer: RefCell<Vec<u8>>,
}

struct InternalStatements {
    begin: Statement<'static>,
    rollback: Statement<'static>,
    version: Statement<'static>,
    schema: Statement<'static>,
}

#[derive(Default)]
struct QueryCache {
    entries: BTreeMap<String, CacheEntry>,
    clock: u64,
}

impl QueryCache {
    fn clear(&mut self) {
        self.entries.clear();
    }
}

struct CacheEntry {
    cached: Arc<Cached>,
    statement: Option<Statement<'static>>,
    /// Whether `statement` still holds scalar bindings from its previous run.
    dirty_params: bool,
    last_used: u64,
}

// SAFETY: a reader moves between threads together with its connection and
// the statements that borrow it, and only the thread holding the reader
// uses them, as SQLite's multi-thread mode allows.
unsafe impl Send for Reader {}

impl Drop for Reader {
    fn drop(&mut self) {
        self.cache.get_mut().clear();
        drop(self.internal.take());
        // SAFETY: `conn` came from `Box::leak`, and no statement borrows it
        // any more.
        drop(unsafe { Box::from_raw(self.conn.as_ptr()) });
    }
}

/// What a reader remembers about a query text.
struct Cached {
    /// The tables the text reads, in order of their lowercase names.
    reads: Box<[Arc<ColumnsRead>]>,
    /// The text reads something that changes without row events.
    every_commit: bool,
    /// How the text numbers its parameters, and its constraint plan;
    /// `None` when SQLite numbers the parameters differently.
    planned: Option<(Parameters, Plan)>,
    /// The result column that holds the window's sort key, if any.
    boundary_column: Option<usize>,
    /// Pre-encoded result-hash column header under the current schema.
    header: HashHeader,
}

impl Reader {
    fn open(db: &LiveDb) -> rusqlite::Result<Reader> {
        let mut conn = open_connection(db.path(), db.options(), true)?;
        let slot = deps::install(&mut conn)?;
        let mut reader = Reader {
            conn: NonNull::from(Box::leak(Box::new(conn))),
            slot,
            cookie: -1,
            schema: Arc::new(Schema::default()),
            views_joined_by_name: BTreeSet::new(),
            internal: None,
            cache: RefCell::new(QueryCache::default()),
            hash_buffer: RefCell::new(Vec::new()),
        };
        // SAFETY: `internal` is dropped before `conn` in `Reader::drop`.
        let conn_ref: &'static Connection = unsafe { reader.conn.as_ref() };
        let begin = conn_ref.prepare("BEGIN")?;
        let rollback = conn_ref.prepare("ROLLBACK")?;
        let version = conn_ref.prepare("SELECT version FROM main._sqlive_meta WHERE id = 0")?;
        let schema = conn_ref.prepare("PRAGMA schema_version")?;
        reader.internal = Some(InternalStatements {
            begin,
            rollback,
            version,
            schema,
        });
        Ok(reader)
    }

    fn conn(&self) -> &Connection {
        // SAFETY: `conn` stays valid until `Drop`.
        unsafe { self.conn.as_ref() }
    }

    /// Loads the schema that `cookie` marks, and forgets each query text's
    /// reads and statement. Statements prepared under an older schema
    /// report its columns until their first step prepares them again.
    fn reload(&mut self, cookie: i64) -> rusqlite::Result<()> {
        self.schema = Arc::new(Schema::load(self.conn())?);
        self.views_joined_by_name = deps::views_joined_by_name(self.conn())?;
        self.cache.get_mut().clear();
        self.cookie = cookie;
        Ok(())
    }

    /// Starts a read transaction and returns its version and schema cookie.
    /// Its statements stay prepared, since every query runs them.
    fn begin(&mut self) -> Result<(Version, i64)> {
        let internal = self.internal.as_mut().expect("internal statements");
        internal.begin.execute([])?;
        let version = internal.version.query_row([], |r| r.get::<_, i64>(0))?;
        let cookie = internal.schema.query_row([], |r| r.get::<_, i64>(0))?;
        self.still_open()?;
        Ok((version as Version, cookie))
    }

    fn rollback(&mut self) -> rusqlite::Result<()> {
        let internal = self.internal.as_mut().expect("internal statements");
        internal.rollback.execute([]).map(|_| ())
    }

    /// Checks that the snapshot's transaction is still open. After an I/O
    /// error SQLite can end it even when the statement reports success, and
    /// later statements would then read the latest version.
    fn still_open(&self) -> Result<()> {
        if self.conn().is_autocommit() {
            return Err(Error::SnapshotEnded);
        }
        Ok(())
    }

    /// The statement for `sql`, taken from the reader until `keep` returns
    /// it, what `sql` reads with its constraint plan, and whether the
    /// statement still holds scalar bindings from its previous run.
    fn statement(&self, sql: &str) -> Result<(Statement<'static>, Arc<Cached>, bool)> {
        // SAFETY: a statement prepared here lives in `cache` or in the
        // query running it, both of which end before `Drop` frees the
        // connection.
        let conn: &'static Connection = unsafe { self.conn.as_ref() };
        {
            let mut cache = self.cache.borrow_mut();
            let cache = &mut *cache;
            if let Some(entry) = cache.entries.get_mut(sql) {
                cache.clock += 1;
                entry.last_used = cache.clock;
                let (statement, dirty) = match entry.statement.take() {
                    Some(statement) => (statement, entry.dirty_params),
                    // A query runs inside another's row mapping, or the
                    // statement was dropped after an error.
                    None => (conn.prepare(sql)?, false),
                };
                entry.dirty_params = false;
                return Ok((statement, entry.cached.clone(), dirty));
            }
        }
        let (prepared, mut reads) = deps::collect(&self.slot, || conn.prepare(sql));
        let statement = prepared?;
        let explains = statement.is_explain() != 0;
        let every_commit =
            deps::resolve(conn, sql, &self.views_joined_by_name, explains, &mut reads)?;
        let planned = constraints::number_parameters(sql)
            .filter(|n| n.agrees(&statement))
            .map(|numbered| {
                let plan = constraints::plan(&numbered, &self.schema, conn);
                (numbered.parameters, plan)
            });
        let boundary_column = planned
            .as_ref()
            .and_then(|(_, plan)| plan.window_column())
            .and_then(|(table, column)| {
                statement.columns_with_metadata().position(|c| {
                    c.database_name() == Some("main")
                        && c.table_name()
                            .is_some_and(|t| t.eq_ignore_ascii_case(table))
                        && c.origin_name()
                            .is_some_and(|c| c.eq_ignore_ascii_case(column))
                })
            });
        let header = HashHeader::from_statement(&statement)?;
        let cached = Arc::new(Cached {
            reads: reads.into_values().map(|read| read.finish()).collect(),
            every_commit,
            planned,
            boundary_column,
            header,
        });
        let mut cache = self.cache.borrow_mut();
        if cache.entries.len() >= CACHED_QUERIES
            && let Some(oldest) = cache
                .entries
                .iter()
                .min_by_key(|(_, entry)| entry.last_used)
                .map(|(key, _)| key.clone())
        {
            cache.entries.remove(&oldest);
        }
        cache.clock += 1;
        let last_used = cache.clock;
        cache.entries.insert(
            sql.to_owned(),
            CacheEntry {
                cached: cached.clone(),
                statement: None,
                dirty_params: false,
                last_used,
            },
        );
        Ok((statement, cached, false))
    }

    /// Keeps a statement `statement` took, in its text's empty slot.
    /// Positional scalar-only runs skip clearing bindings (the next
    /// positional run overwrites every slot, and a named run clears via
    /// `dirty_params`); runs with `Text`/`Blob` values or named parameters
    /// reset every parameter to `NULL` immediately so large buffers are
    /// released and omitted named parameters stay `NULL`.
    fn keep(&self, sql: &str, mut statement: Statement<'static>, values: &ParamValues) {
        let count = statement.parameter_count();
        let has_heap_binding = values
            .positional
            .iter()
            .chain(values.named.iter().map(|(_, v)| v))
            .any(|v| matches!(v, Value::Text(_) | Value::Blob(_)));
        let (released, dirty_params) = if count == 0 {
            (true, false)
        } else if !has_heap_binding && values.named.is_empty() {
            (true, true)
        } else {
            let released =
                (1..=count).all(|i| statement.raw_bind_parameter(i, Value::Null).is_ok());
            (released, false)
        };
        if released
            && let Some(entry) = self.cache.borrow_mut().entries.get_mut(sql)
            && entry.statement.is_none()
        {
            entry.statement = Some(statement);
            entry.dirty_params = dirty_params;
        }
    }
}

/// Idle read-only connections, at most one per slot. Each thread visits
/// the slots starting from the one its number picks, so a connection tends
/// to stay with the thread that last used it, and threads seldom wait on
/// one another. Every visit from one thread runs the slots in the same
/// cyclic order, so the readers a thread gets depend on its order of takes
/// and returns alone, whatever its number: a seed replays the same way on
/// any thread.
pub(crate) struct Readers {
    slots: Box<[Mutex<Option<Reader>>]>,
}

/// Numbers threads in the order they first visit the slots.
static THREADS: AtomicUsize = AtomicUsize::new(0);

thread_local! {
    static THREAD: usize = THREADS.fetch_add(1, Ordering::Relaxed);
}

impl Readers {
    pub fn new(slots: usize) -> Readers {
        Readers {
            slots: (0..slots).map(|_| Mutex::new(None)).collect(),
        }
    }

    /// The slots in the order this thread visits them. A thread whose
    /// number is gone, as while its thread-locals drop, starts at the first.
    fn visit(&self) -> impl Iterator<Item = &Mutex<Option<Reader>>> {
        let first = THREAD.try_with(|thread| *thread).unwrap_or(0);
        let count = self.slots.len();
        (0..count).map(move |i| &self.slots[(first + i) % count])
    }

    fn take(&self) -> Option<Reader> {
        self.visit().find_map(|slot| crate::lock(slot).take())
    }

    /// Closes every idle reader.
    pub fn close(&self) {
        for slot in &self.slots {
            drop(crate::lock(slot).take());
        }
    }

    /// Keeps `reader` in the first empty slot, or closes it when every slot
    /// holds one.
    fn keep(&self, reader: Reader) {
        let mut reader = Some(reader);
        for slot in self.visit() {
            let mut slot = crate::lock(slot);
            if slot.is_none() {
                *slot = reader.take();
                return;
            }
        }
    }
}

/// A read transaction on one version of the database. Every query in it
/// sees the same rows and reports the same version.
pub struct Snapshot<'db> {
    db: &'db LiveDb,
    reader: Option<Reader>,
    version: Version,
}

impl LiveDb {
    /// Starts a snapshot at the latest published version.
    pub fn snapshot(&self) -> Result<Snapshot<'_>> {
        let mut reader = match self.readers.take() {
            Some(reader) => reader,
            None => Reader::open(self)?,
        };
        match reader.begin() {
            Ok((version, schema)) => {
                // The snapshot may see a commit before its event is
                // published; a result's version must be one the log has
                // reached, so `changes_since` can follow it.
                self.log.catch_up(version);
                if schema != reader.cookie
                    && let Err(e) = reader.reload(schema)
                {
                    self.release(reader);
                    return Err(e.into());
                }
                Ok(Snapshot {
                    db: self,
                    reader: Some(reader),
                    version,
                })
            }
            Err(e) => {
                self.release(reader);
                Err(e)
            }
        }
    }

    /// Runs one query in a fresh snapshot.
    pub fn query<T>(
        &self,
        sql: &str,
        params: impl QueryParams,
        map: impl FnMut(&rusqlite::Row<'_>) -> rusqlite::Result<T>,
    ) -> Result<QueryResult<T>> {
        self.snapshot()?.query(sql, params, map)
    }

    /// Runs a query again in a fresh snapshot and compares its rows with a
    /// previous result's hash. See [`Snapshot::rerun`].
    pub fn rerun<T>(
        &self,
        sql: &str,
        params: impl QueryParams,
        previous: ResultHash,
        map: impl FnMut(&rusqlite::Row<'_>) -> rusqlite::Result<T>,
    ) -> Result<QueryResult<T>> {
        self.snapshot()?.rerun(sql, params, previous, map)
    }

    /// Returns a reader to the pool once its transaction has ended.
    fn release(&self, mut reader: Reader) {
        if !reader.conn().is_autocommit() && reader.rollback().is_err() {
            return;
        }
        self.readers.keep(reader);
    }
}

impl Snapshot<'_> {
    pub fn version(&self) -> Version {
        self.version
    }

    /// Runs a read-only query. `params` binds `?N` and named parameters, as
    /// rusqlite's do. A query may not run `PRAGMA`, `ATTACH`, `DETACH`, or
    /// transaction statements.
    pub fn query<T>(
        &self,
        sql: &str,
        params: impl QueryParams,
        map: impl FnMut(&rusqlite::Row<'_>) -> rusqlite::Result<T>,
    ) -> Result<QueryResult<T>> {
        self.run(sql, params, None, map)
    }

    /// Runs a query again and compares its rows with `previous`, the hash
    /// of an earlier result. When they hash the same, the result is
    /// `unchanged` and carries no rows, so the app has nothing to push. It
    /// still carries this snapshot's version, read set and hash, which
    /// replace the earlier result's. The rows are mapped as they are read,
    /// then dropped if unchanged.
    pub fn rerun<T>(
        &self,
        sql: &str,
        params: impl QueryParams,
        previous: ResultHash,
        map: impl FnMut(&rusqlite::Row<'_>) -> rusqlite::Result<T>,
    ) -> Result<QueryResult<T>> {
        self.run(sql, params, Some(previous), map)
    }

    fn run<T>(
        &self,
        sql: &str,
        params: impl QueryParams,
        previous: Option<ResultHash>,
        mut map: impl FnMut(&rusqlite::Row<'_>) -> rusqlite::Result<T>,
    ) -> Result<QueryResult<T>> {
        let reader = self
            .reader
            .as_ref()
            .expect("a snapshot holds its reader until it drops");
        reader.still_open()?;
        let values = params.into_values()?;
        let (mut statement, cached, dirty_params) = reader.statement(sql)?;
        if !statement.readonly() {
            return Err(Error::Unsupported(format!("a query that writes: {sql}")));
        }
        bind(&mut statement, &values, dirty_params)?;
        let analysis = match &cached.planned {
            Some((numbered, plan)) => plan.bind(&numbered.values(&values), reader.conn()),
            None => Analysis::default(),
        };
        let boundary_column = analysis.window.as_ref().and(cached.boundary_column);
        // Only the row that fills the window bounds it.
        let filling = analysis.window.as_ref().map(|plan| plan.limit);
        let mut boundary = None;
        let mut hasher = RowHasher::new(reader.hash_buffer.take(), &cached.header);
        let mut rows = statement.raw_query();
        let mut out = Vec::new();
        while let Some(row) = rows.next()? {
            if let Some(i) = boundary_column
                && filling == Some(out.len() as u64 + 1)
            {
                boundary = Some(owned(row.get_ref(i)?));
            }
            hasher.row(row)?;
            out.push(map(row)?);
        }
        drop(rows);
        reader.still_open()?;
        let tables = constrain(&cached.reads, analysis, boundary);
        let (hash, buffer) = hasher.finish();
        *reader.hash_buffer.borrow_mut() = buffer;
        reader.keep(sql, statement, &values);
        let unchanged = previous == Some(hash);
        if unchanged {
            out = Vec::new();
        }
        Ok(QueryResult {
            rows: out,
            version: self.version,
            read_set: ReadSet::new(self.version, tables, cached.every_commit),
            hash,
            unchanged,
        })
    }
}

impl Drop for Snapshot<'_> {
    fn drop(&mut self) {
        if let Some(reader) = self.reader.take() {
            self.db.release(reader);
        }
    }
}

/// Each table a query reads, with each analyzed one narrowed to the rows
/// its constraints allow. A `LIMIT` window also bounds the rows at
/// `boundary`, the sort key of the row that filled it, if one did; a
/// `LIMIT 0` result depends on no rows at all.
fn constrain(reads: &[Arc<ColumnsRead>], analysis: Analysis, boundary: Option<Value>) -> Tables {
    let mut tables = analysis.tables;
    if let Some(plan) = analysis.window {
        let condition = match boundary {
            _ if plan.limit == 0 => Some(Condition::Never),
            // Text that converted lossily cannot bound the window exactly,
            // and a last row of `NULL`s that sort last bounds nothing.
            Some(Value::Text(text)) if text.contains('\u{FFFD}') => None,
            Some(Value::Null) if !plan.nulls_first => None,
            Some(boundary) => Some(Condition::Window {
                boundary,
                descending: plan.descending,
                nulls_first: plan.nulls_first,
            }),
            None => None,
        };
        if let Some(condition) = condition {
            let constraint = Constraint {
                column: plan.column,
                collation: plan.collation,
                condition,
            };
            match &mut tables {
                AnalyzedTables::One(table, constraints) if *table == plan.table => {
                    constraints.push(constraint);
                }
                AnalyzedTables::Many(map) => {
                    if let Some(conjunctions) = map.get_mut(&plan.table)
                        && let [constraints] = conjunctions.as_mut_slice()
                    {
                        constraints.push(constraint);
                    }
                }
                _ => {}
            }
        }
    }
    match reads {
        [] => Tables::Empty,
        [read] => {
            let filter = match tables {
                AnalyzedTables::One(table, constraints) if &*table == read.key() => {
                    Filter::one(constraints)
                }
                AnalyzedTables::Many(mut map) => {
                    map.remove(read.key()).map_or(Filter::All, Filter::any_of)
                }
                _ => Filter::All,
            };
            Tables::One(TableRead::new(read.clone(), filter))
        }
        reads => {
            let (mut single, mut many) = match tables {
                AnalyzedTables::One(table, constraints) => (Some((table, constraints)), None),
                AnalyzedTables::Many(map) => (None, Some(map)),
                AnalyzedTables::Empty => (None, None),
            };
            let out: Box<[TableRead]> = reads
                .iter()
                .map(|read| {
                    let filter = if let Some((table, _)) = &single
                        && &**table == read.key()
                    {
                        Filter::one(single.take().unwrap().1)
                    } else if let Some(map) = &mut many {
                        map.remove(read.key()).map_or(Filter::All, Filter::any_of)
                    } else {
                        Filter::All
                    };
                    TableRead::new(read.clone(), filter)
                })
                .collect();
            Tables::Many(out)
        }
    }
}

/// Binds every parameter `values` holds. Positional values must fill the
/// statement's parameters exactly, as rusqlite requires; named parameters
/// reset any stale bindings to `NULL` first when `dirty_params` is set.
fn bind(statement: &mut Statement<'_>, values: &ParamValues, dirty_params: bool) -> Result<()> {
    let expected = statement.parameter_count();
    if values.positional.len() > expected
        || (values.named.is_empty() && values.positional.len() != expected)
    {
        return Err(
            rusqlite::Error::InvalidParameterCount(values.positional.len(), expected).into(),
        );
    }
    if dirty_params && !values.named.is_empty() {
        for i in 1..=expected {
            statement.raw_bind_parameter(i, Value::Null)?;
        }
    }
    for (i, value) in values.positional.iter().enumerate() {
        statement.raw_bind_parameter(i + 1, value)?;
    }
    for (name, value) in &values.named {
        let index = statement
            .parameter_index(name)?
            .ok_or_else(|| rusqlite::Error::InvalidParameterName(name.clone()))?;
        statement.raw_bind_parameter(index, value)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Options;

    #[test]
    fn query_cache_evicts_least_recently_used_entry() {
        let dir = std::env::temp_dir().join(format!("sqlive-lru-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("lru.db");
        let db = LiveDb::open_with(
            path.to_string_lossy(),
            Options {
                readers: 1,
                ..Options::default()
            },
        )
        .unwrap();
        db.write(|tx| tx.execute_batch("CREATE TABLE t (a INTEGER); INSERT INTO t VALUES (1);"))
            .unwrap();

        let hot = "SELECT a FROM t WHERE a = ?1";
        let oldest = "/* cold-0 */ SELECT a FROM t WHERE a = ?1";
        let snapshot = db.snapshot().unwrap();
        snapshot.query(hot, [1], |r| r.get::<_, i64>(0)).unwrap();
        snapshot.query(oldest, [1], |r| r.get::<_, i64>(0)).unwrap();
        for i in 1..CACHED_QUERIES {
            // Touch `hot` halfway through so it is strictly newer than `oldest`.
            if i == CACHED_QUERIES / 2 {
                snapshot.query(hot, [1], |r| r.get::<_, i64>(0)).unwrap();
            }
            let sql = format!("/* cold-{i} */ SELECT a FROM t WHERE a = ?1");
            snapshot.query(&sql, [1], |r| r.get::<_, i64>(0)).unwrap();
        }
        let reader = snapshot.reader.as_ref().unwrap();
        let cache = reader.cache.borrow();
        assert_eq!(cache.entries.len(), CACHED_QUERIES);
        assert!(cache.entries.contains_key(hot), "hot query stays cached");
        assert!(
            !cache.entries.contains_key(oldest),
            "least recently used query is evicted"
        );
        drop(cache);
        drop(snapshot);
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
