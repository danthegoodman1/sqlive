//! The live database: one writer connection that records every committed
//! transaction's net row changes, and the log those changes go to.

use crate::capture::{self, Capture, Captured, Key, Raw, Touch, owned};
use crate::error::{Error, Result};
use crate::event::{CommitEvent, Op, Row, RowChange, Version};
use crate::log::{Changes, Log};
use crate::read::Readers;
use crate::read_set::ReadSet;
use crate::schema::{META_TABLE, ROWID_BATCH, Schema, Table};
use rusqlite::hooks::{AuthAction, AuthContext, Authorization, TransactionOperation};
use rusqlite::{
    CachedStatement, Connection, OpenFlags, Transaction, TransactionBehavior, params_from_iter,
};
use std::collections::btree_map::{BTreeMap, Entry};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// How [`LiveDb::open_with`] opens a database.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct Options {
    /// The SQLite VFS to open the database with; `None` for the default.
    pub vfs: Option<String>,
    /// Read-only connections kept open for queries.
    pub readers: usize,
    /// Commit events the log retains for [`LiveDb::changes_since`].
    pub log_capacity: usize,
    /// Bytes of commit events the log retains, beside `log_capacity`. The
    /// oldest events drop first, and the newest stays whatever its size.
    pub log_bytes: usize,
    /// Rows of one table a transaction's event lists. A transaction that
    /// touches more names the table in [`CommitEvent::whole_tables`] and
    /// lists none of its rows, which bounds the memory a bulk write takes.
    pub table_changes: usize,
    pub busy_timeout: Duration,
    /// WAL pages after which a commit checkpoints (`wal_autocheckpoint`).
    pub checkpoint_pages: u32,
}

impl Options {
    pub fn with_vfs(mut self, vfs: Option<String>) -> Self {
        self.vfs = vfs;
        self
    }

    pub fn with_readers(mut self, readers: usize) -> Self {
        self.readers = readers;
        self
    }

    pub fn with_log_capacity(mut self, log_capacity: usize) -> Self {
        self.log_capacity = log_capacity;
        self
    }

    pub fn with_log_bytes(mut self, log_bytes: usize) -> Self {
        self.log_bytes = log_bytes;
        self
    }

    pub fn with_table_changes(mut self, table_changes: usize) -> Self {
        self.table_changes = table_changes;
        self
    }

    pub fn with_busy_timeout(mut self, busy_timeout: Duration) -> Self {
        self.busy_timeout = busy_timeout;
        self
    }

    pub fn with_checkpoint_pages(mut self, checkpoint_pages: u32) -> Self {
        self.checkpoint_pages = checkpoint_pages;
        self
    }
}

impl Default for Options {
    fn default() -> Options {
        Options {
            vfs: None,
            readers: 4,
            log_capacity: 4096,
            log_bytes: 64 << 20,
            table_changes: 10_000,
            busy_timeout: Duration::from_secs(5),
            checkpoint_pages: 1000,
        }
    }
}

/// A SQLite database whose writes publish commit events.
pub struct LiveDb {
    path: String,
    options: Options,
    writer: Mutex<Writer>,
    /// Idle read-only connections, at most `options.readers`.
    pub(crate) readers: Arc<Readers>,
    pub(crate) log: Arc<Log>,
}

struct Writer {
    conn: Connection,
    capture: Arc<Mutex<Capture>>,
    /// True while SqLive runs its own statements; false while the caller's
    /// closure runs, when the authorizer guards the transaction.
    internal: Arc<AtomicBool>,
    /// True only while SqLive runs its own `COMMIT` or `VACUUM`; the commit
    /// hook refuses every other commit.
    committing: Arc<AtomicBool>,
    /// Set whenever SQLite rolls a transaction back; cleared as each write
    /// begins.
    rolled_back: Arc<AtomicBool>,
    seen: Arc<Seen>,
    schema: Arc<Schema>,
    /// A failed commit or vacuum left this process unsure of the database's
    /// state; the next write reads the version back, resets the log, and
    /// sets `schema_changed`.
    unsure: bool,
}

/// Statements the authorizer saw a write prepare. `ROLLBACK TO` restores the
/// schema cookie, so a write that ran both kinds may have recorded rows of a
/// table that no longer exists.
#[derive(Default)]
struct Seen {
    table_change: AtomicBool,
    rollback_to: AtomicBool,
}

impl Seen {
    /// Whether the write may have undone a change to a table.
    fn undone(&self) -> bool {
        self.table_change.load(Ordering::Relaxed) && self.rollback_to.load(Ordering::Relaxed)
    }

    /// Forgets the last write's statements; returns whether there were any.
    fn clear(&self) -> bool {
        self.table_change.swap(false, Ordering::Relaxed)
            | self.rollback_to.swap(false, Ordering::Relaxed)
    }
}

/// Statements a `write` closure may not run: they would end the transaction
/// early, change durability, bypass schema tracking, or reach another database.
const GUARDED_PRAGMAS: [&str; 6] = [
    "journal_mode",
    "synchronous",
    "locking_mode",
    "query_only",
    "writable_schema",
    "schema_version",
];

impl LiveDb {
    /// Opens or creates a database with the default [`Options`].
    pub fn open(path: impl AsRef<str>) -> Result<LiveDb> {
        LiveDb::open_with(path, Options::default())
    }

    pub fn open_with(path: impl AsRef<str>, options: Options) -> Result<LiveDb> {
        let path = path.as_ref().to_owned();
        let mut conn = open_connection(&path, &options, false)?;
        // SqLive compares text by its UTF-8 bytes, while a UTF-16 database
        // orders and matches text by its UTF-16 code units.
        let encoding: String = conn.query_row("PRAGMA encoding", [], |r| r.get(0))?;
        if encoding != "UTF-8" {
            return Err(Error::Unsupported(format!(
                "text encoding {encoding}; SqLive needs UTF-8"
            )));
        }
        let mode: String = conn.query_row("PRAGMA journal_mode = WAL", [], |r| r.get(0))?;
        if !mode.eq_ignore_ascii_case("wal") {
            return Err(Error::Unsupported(format!(
                "journal mode {mode}; SqLive needs WAL"
            )));
        }
        conn.pragma_update(None, "synchronous", "FULL")?;
        conn.pragma_update(None, "foreign_keys", true)?;
        conn.pragma_update(None, "wal_autocheckpoint", options.checkpoint_pages)?;
        // `schema` holds the schema cookie as of the last commit, so a cookie
        // that moves without a commit, as `VACUUM` moves it, shows.
        conn.execute_batch(&format!(
            "BEGIN IMMEDIATE;
             CREATE TABLE IF NOT EXISTS main.{META_TABLE} (
                 id INTEGER PRIMARY KEY CHECK (id = 0),
                 version INTEGER NOT NULL,
                 schema INTEGER NOT NULL
             );
             INSERT OR IGNORE INTO main.{META_TABLE}
                 VALUES (0, 0, (SELECT schema_version FROM pragma_schema_version));
             COMMIT;"
        ))?;
        let meta = read_meta(&conn)?;
        let schema = Arc::new(Schema::load(&conn)?);
        let capture = Arc::new(Mutex::new(Capture::default()));
        capture::install(&mut conn, capture.clone())?;
        let internal = Arc::new(AtomicBool::new(true));
        let seen = Arc::new(Seen::default());
        install_guard(&mut conn, internal.clone(), seen.clone())?;
        // After an error, SQLite can roll a transaction back, sometimes
        // without failing the statement, and run later statements each in a
        // transaction of its own. Refusing every commit but SqLive's own
        // keeps a write atomic, and the rollback hook records the rollback.
        let committing = Arc::new(AtomicBool::new(false));
        let allowed = committing.clone();
        conn.commit_hook(Some(move || !allowed.load(Ordering::Relaxed)))?;
        let rolled_back = Arc::new(AtomicBool::new(false));
        let flag = rolled_back.clone();
        conn.rollback_hook(Some(move || flag.store(true, Ordering::Relaxed)))?;
        let moved = schema.version != meta.schema;
        let log = Arc::new(Log::new(
            meta.version,
            options.log_capacity,
            options.log_bytes,
        ));
        let readers = Arc::new(Readers::new(options.readers));
        let db = LiveDb {
            path,
            options,
            writer: Mutex::new(Writer {
                conn,
                capture,
                internal,
                committing,
                rolled_back,
                seen,
                schema,
                unsure: false,
            }),
            readers,
            log,
        };
        if moved {
            // The schema moved after the last commit, as when a `VACUUM`
            // ran and its event never committed: publish the change now, so
            // a consumer that resumes from before it reloads.
            let mut writer = crate::lock(&db.writer);
            match db.commit::<(), std::convert::Infallible>(&mut writer, |_| Ok(()), true)? {
                Ok(_) => {}
                Err(never) => match never {},
            }
        }
        Ok(db)
    }

    /// The path the database was opened with.
    pub fn path(&self) -> &str {
        &self.path
    }

    pub fn options(&self) -> &Options {
        &self.options
    }

    /// The latest version the log has reached: the newest published commit,
    /// or a newer one a snapshot found the database already held, as after a
    /// commit whose outcome was uncertain.
    pub fn version(&self) -> Version {
        self.log.latest()
    }

    /// Runs `f` inside a transaction and commits it, publishing one commit
    /// event. Returns `f`'s value and the commit's version.
    ///
    /// `f` may run any SQL, savepoints included, but not `BEGIN`, `COMMIT`
    /// or `ROLLBACK`. If `f` fails, the transaction rolls back and nothing is
    /// published. If `COMMIT` reports an error but the transaction took
    /// effect, `write` publishes the event and succeeds.
    pub fn write<T>(
        &self,
        f: impl FnOnce(&Transaction<'_>) -> rusqlite::Result<T>,
    ) -> Result<(T, Version)> {
        match self.try_write(f)? {
            Ok(committed) => Ok(committed),
            Err(error) => Err(error.into()),
        }
    }

    /// Runs `f` inside a transaction and commits it if `f` returns `Ok`,
    /// publishing one commit event. If `f` returns `Err(error)`, the
    /// transaction rolls back without bumping the version or publishing an
    /// event, returning `Ok(Err(error))`.
    pub fn try_write<T, E>(
        &self,
        f: impl FnOnce(&Transaction<'_>) -> std::result::Result<T, E>,
    ) -> Result<std::result::Result<(T, Version), E>> {
        let mut writer = crate::lock(&self.writer);
        self.commit(&mut writer, f, false)
    }

    /// Runs `VACUUM`, then publishes an event with `schema_changed` set,
    /// since vacuuming can renumber rowids. If either step fails, `VACUUM`
    /// may still have taken effect, so every open stream lags, and the next
    /// write, or the next open, publishes `schema_changed`.
    pub fn vacuum(&self) -> Result<Version> {
        let mut writer = crate::lock(&self.writer);
        let vacuumed = {
            let _allowed = Allowed::enter(&writer.committing);
            writer.conn.execute_batch("VACUUM")
        };
        let result = match vacuumed {
            Ok(()) => self
                .commit::<(), std::convert::Infallible>(&mut writer, |_| Ok(()), true)
                .map(|outcome| match outcome {
                    Ok(((), version)) => version,
                    Err(never) => match never {},
                }),
            Err(error) => Err(error.into()),
        };
        if result.is_err() {
            self.doubt(&mut writer);
        }
        result
    }

    /// Records that the database may have changed without an event: every
    /// open stream lags, and the next write sets `schema_changed`.
    fn doubt(&self, writer: &mut Writer) {
        writer.unsure = true;
        self.log.reset(self.log.latest());
    }

    /// A stream of the events committed after now.
    pub fn changes(&self) -> Changes {
        self.log.from_latest()
    }

    /// A stream of the events after `version`, starting with any the log
    /// still retains. A `version` older than the log yields
    /// [`Error::Lagged`].
    pub fn changes_since(&self, version: Version) -> Result<Changes> {
        self.log.since(version)
    }

    /// Reports whether any commit event in `(read_set.version(), through]`
    /// intersects `read_set`.
    ///
    /// Returns `Ok(false)` when `through <= read_set.version()` or when none
    /// of the intervening events intersect `read_set`. Returns
    /// [`Error::Lagged`] if the log no longer retains the range, or
    /// [`Error::FutureVersion`] if `through` has not committed.
    pub fn intersects_since(&self, read_set: &ReadSet, through: Version) -> Result<bool> {
        self.log.intersects_since(read_set, through)
    }

    fn commit<T, E>(
        &self,
        writer: &mut Writer,
        f: impl FnOnce(&Transaction<'_>) -> std::result::Result<T, E>,
        schema_changed: bool,
    ) -> Result<std::result::Result<(T, Version), E>> {
        struct CleanUp<'a> {
            db: &'a LiveDb,
            writer: &'a mut Writer,
        }
        impl Drop for CleanUp<'_> {
            fn drop(&mut self) {
                if !self.writer.conn.is_autocommit()
                    && self.writer.conn.execute_batch("ROLLBACK").is_err()
                    && !self.writer.conn.is_autocommit()
                {
                    self.db.doubt(self.writer);
                }
            }
        }
        let guard = CleanUp { db: self, writer };
        self.attempt(guard.writer, f, schema_changed)
    }

    fn attempt<T, E>(
        &self,
        writer: &mut Writer,
        f: impl FnOnce(&Transaction<'_>) -> std::result::Result<T, E>,
        force_schema_changed: bool,
    ) -> Result<std::result::Result<(T, Version), E>> {
        let Writer {
            conn,
            capture,
            internal,
            committing,
            rolled_back,
            seen,
            schema,
            unsure,
        } = writer;
        if seen.clear() {
            // A cached statement runs again without the authorizer.
            conn.flush_prepared_statement_cache();
        }
        let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
        rolled_back.store(false, Ordering::Relaxed);
        let meta = read_meta(&tx)?;
        if meta.version != self.log.latest() {
            self.log.reset(meta.version);
        }
        // A failed write may have changed the database without an event, so
        // this one tells every consumer to reload.
        let suspect = *unsure;
        let before = schema_version(&tx)?;
        // A schema that moved since the last commit moved outside any write,
        // as it does when a `VACUUM` runs and its event fails to commit.
        let moved_outside = before != meta.schema;
        if before != schema.version {
            *schema = Arc::new(Schema::load(&tx)?);
        }
        let recording = Recording::begin(capture, schema.clone(), self.options.table_changes);
        let value = {
            let _caller = CallerScope::enter(internal);
            match f(&tx) {
                Ok(value) => value,
                Err(error) => return Ok(Err(error)),
            }
        };
        if ended(rolled_back, &tx) {
            return Err(Error::RolledBack);
        }
        let after = schema_version(&tx)?;
        let schema_changed =
            force_schema_changed || suspect || moved_outside || after != before || seen.undone();
        // Recording continues through the version bump, so nothing a write
        // sets off goes unrecorded.
        let version = bump_version(&tx, after)?;
        let captured = recording.finish();
        let schema_changed = schema_changed || captured.unaccounted;
        // A schema change already tells every consumer to reload.
        let (changes, whole_tables, reloaded) = if schema_changed {
            (Vec::new(), Vec::new(), Some(Arc::new(Schema::load(&tx)?)))
        } else {
            (
                net_changes(&tx, captured.touched)?,
                captured.whole_tables,
                None,
            )
        };
        let event = CommitEvent {
            version,
            schema_changed,
            changes,
            whole_tables,
        };
        if ended(rolled_back, &tx) {
            return Err(Error::RolledBack);
        }
        // Readers may see this version before it is published; they wait
        // until the commit's outcome is settled.
        let _in_flight = self.log.begin_commit();
        let committed = {
            let _allowed = Allowed::enter(committing);
            tx.commit()
        };
        match committed {
            Ok(()) => {
                if let Some(reloaded) = reloaded {
                    *schema = reloaded;
                }
                *unsure = false;
                self.log.publish(event);
                Ok(Ok((value, version)))
            }
            Err(error) => {
                // The transaction may have taken effect anyway, as when the
                // commit succeeded and a later step failed.
                if !conn.is_autocommit() {
                    let _ = conn.execute_batch("ROLLBACK");
                }
                match read_version(conn) {
                    Ok(seen) if seen == version => {
                        if let Some(reloaded) = reloaded {
                            *schema = reloaded;
                        }
                        *unsure = false;
                        self.log.publish(event);
                        Ok(Ok((value, version)))
                    }
                    Ok(seen) if seen + 1 == version => Err(error.into()),
                    _ => {
                        *unsure = true;
                        self.log.reset(self.log.latest());
                        Err(error.into())
                    }
                }
            }
        }
    }
}

/// Whether SQLite ended a write's transaction on its own. A `SAVEPOINT`
/// after an automatic rollback opens a new transaction, so the rollback
/// hook's flag tells where the autocommit state cannot.
fn ended(rolled_back: &AtomicBool, tx: &Transaction<'_>) -> bool {
    rolled_back.load(Ordering::Relaxed) || tx.is_autocommit()
}

/// Lets SqLive's own commit through the commit hook until it drops.
struct Allowed<'a>(&'a AtomicBool);

impl<'a> Allowed<'a> {
    fn enter(committing: &'a AtomicBool) -> Allowed<'a> {
        committing.store(true, Ordering::Relaxed);
        Allowed(committing)
    }
}

impl Drop for Allowed<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Relaxed);
    }
}

impl Drop for LiveDb {
    fn drop(&mut self) {
        self.log.close();
        // The writer closes last, so when no other connection has the
        // database open it checkpoints the WAL into the database file and
        // deletes it. A read-only connection closing last leaves the WAL in
        // place.
        self.readers.close();
    }
}

/// Records the preupdate hook's changes until finished or dropped.
struct Recording<'a>(&'a Mutex<Capture>);

impl<'a> Recording<'a> {
    fn begin(capture: &'a Mutex<Capture>, schema: Arc<Schema>, limit: usize) -> Recording<'a> {
        crate::lock(capture).begin(schema, limit);
        Recording(capture)
    }

    fn finish(self) -> Captured {
        let captured = crate::lock(self.0).finish();
        std::mem::forget(self);
        captured
    }
}

impl Drop for Recording<'_> {
    fn drop(&mut self) {
        crate::lock(self.0).finish();
    }
}

/// Marks the span where the caller's closure runs.
struct CallerScope<'a>(&'a AtomicBool);

impl<'a> CallerScope<'a> {
    fn enter(internal: &'a AtomicBool) -> CallerScope<'a> {
        internal.store(false, Ordering::Relaxed);
        CallerScope(internal)
    }
}

impl Drop for CallerScope<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

pub(crate) fn open_connection(
    path: &str,
    options: &Options,
    read_only: bool,
) -> rusqlite::Result<Connection> {
    let flags = if read_only {
        OpenFlags::SQLITE_OPEN_READ_ONLY
            | OpenFlags::SQLITE_OPEN_URI
            | OpenFlags::SQLITE_OPEN_NO_MUTEX
    } else {
        OpenFlags::SQLITE_OPEN_READ_WRITE
            | OpenFlags::SQLITE_OPEN_CREATE
            | OpenFlags::SQLITE_OPEN_URI
            | OpenFlags::SQLITE_OPEN_NO_MUTEX
    };
    let conn = match &options.vfs {
        Some(vfs) => Connection::open_with_flags_and_vfs(path, flags, vfs.as_str())?,
        None => Connection::open_with_flags(path, flags)?,
    };
    conn.busy_timeout(options.busy_timeout)?;
    Ok(conn)
}

fn install_guard(
    conn: &mut Connection,
    internal: Arc<AtomicBool>,
    seen: Arc<Seen>,
) -> rusqlite::Result<()> {
    conn.authorizer(Some(move |context: AuthContext<'_>| {
        if internal.load(Ordering::Relaxed) {
            return Authorization::Allow;
        }
        match context.action {
            AuthAction::CreateTable { .. }
            | AuthAction::CreateVtable { .. }
            | AuthAction::DropTable { .. }
            | AuthAction::DropVtable { .. }
            | AuthAction::AlterTable { .. } => seen.table_change.store(true, Ordering::Relaxed),
            AuthAction::Savepoint {
                operation: TransactionOperation::Rollback,
                ..
            } => seen.rollback_to.store(true, Ordering::Relaxed),
            _ => {}
        }
        let meta = |table: &str| table.eq_ignore_ascii_case(META_TABLE);
        match context.action {
            AuthAction::Transaction { .. }
            | AuthAction::Attach { .. }
            | AuthAction::Detach { .. } => Authorization::Deny,
            AuthAction::Insert { table_name }
            | AuthAction::Delete { table_name }
            | AuthAction::Update { table_name, .. }
            | AuthAction::DropTable { table_name }
            | AuthAction::DropTempTable { table_name }
            | AuthAction::CreateTempTable { table_name }
            | AuthAction::CreateView {
                view_name: table_name,
            }
            | AuthAction::CreateTempView {
                view_name: table_name,
            }
            | AuthAction::DropView {
                view_name: table_name,
            }
            | AuthAction::DropTempView {
                view_name: table_name,
            }
            | AuthAction::AlterTable { table_name, .. }
            | AuthAction::CreateTrigger { table_name, .. }
            | AuthAction::CreateTempTrigger { table_name, .. }
            | AuthAction::CreateIndex { table_name, .. }
            | AuthAction::CreateTempIndex { table_name, .. }
                if meta(table_name) =>
            {
                Authorization::Deny
            }
            AuthAction::Pragma {
                pragma_name,
                pragma_value: Some(_),
            } if GUARDED_PRAGMAS
                .iter()
                .any(|p| p.eq_ignore_ascii_case(pragma_name)) =>
            {
                Authorization::Deny
            }
            _ => Authorization::Allow,
        }
    }))
}

const READ_VERSION_SQL: &str = "SELECT version FROM main._sqlive_meta WHERE id = 0";
const READ_META_SQL: &str = "SELECT version, schema FROM main._sqlive_meta WHERE id = 0";
const BUMP_VERSION_SQL: &str = "UPDATE main._sqlive_meta SET version = version + 1, schema = ?1 WHERE id = 0 RETURNING version";
const SCHEMA_VERSION_SQL: &str = "PRAGMA schema_version";

pub(crate) fn read_version(conn: &Connection) -> rusqlite::Result<Version> {
    debug_assert_eq!(META_TABLE, "_sqlive_meta");
    conn.prepare_cached(READ_VERSION_SQL)?
        .query_row([], |r| r.get::<_, i64>(0))
        .map(|v| v as Version)
}

/// What `_sqlive_meta` records about the last commit.
struct Meta {
    version: Version,
    /// The schema cookie the last commit left.
    schema: i64,
}

fn read_meta(conn: &Connection) -> rusqlite::Result<Meta> {
    debug_assert_eq!(META_TABLE, "_sqlive_meta");
    conn.prepare_cached(READ_META_SQL)?.query_row([], |r| {
        Ok(Meta {
            version: r.get::<_, i64>(0)? as Version,
            schema: r.get(1)?,
        })
    })
}

/// Advances the version, recording the schema cookie the commit leaves.
/// `RETURNING` makes SQLite open a statement transaction, which tells each
/// virtual table to write what it holds back for the commit, as FTS5 holds
/// its index entries, while the changes are still recorded.
fn bump_version(conn: &Connection, schema: i64) -> rusqlite::Result<Version> {
    debug_assert_eq!(META_TABLE, "_sqlive_meta");
    conn.prepare_cached(BUMP_VERSION_SQL)?
        .query_row([schema], |r| r.get::<_, i64>(0))
        .map(|v| v as Version)
}

fn schema_version(conn: &Connection) -> rusqlite::Result<i64> {
    conn.prepare_cached(SCHEMA_VERSION_SQL)?
        .query_row([], |r| r.get(0))
}

/// Minimum sparse rowids in one table before batching with `WHERE rowid IN (...)`.
const SPARSE_BATCH_THRESHOLD: usize = 4;

/// Whether `touched` is already partitioned into contiguous ascending rowid
/// runs (length >= 2) and `WITHOUT ROWID` touches, so sorting/reordering
/// cannot batch any further and streaming directly avoids a `slots` buffer.
fn already_contiguous(touched: &[Touch]) -> bool {
    let mut i = 0;
    while i < touched.len() {
        match touched[i].key {
            Key::PrimaryKey(_) => i += 1,
            Key::Rowid(_) => {
                let end = run_end(touched, i);
                if end - i < 2 {
                    return false;
                }
                i = end;
            }
        }
    }
    true
}

/// The end of the run of touches from `start` whose rowids in one table
/// count up by one.
fn run_end(touched: &[Touch], start: usize) -> usize {
    let mut end = start + 1;
    while let Some(next) = touched.get(end)
        && let (Key::Rowid(previous), Key::Rowid(rowid)) = (&touched[end - 1].key, &next.key)
        && next.table.index == touched[start].table.index
        && previous.checked_add(1) == Some(*rowid)
    {
        end += 1;
    }
    end
}

/// Reads each touched row back and compares it with its first old value,
/// returning net changes in exact first-touch order.
///
/// Sequential bulk writes stream directly without a reordering buffer.
/// Otherwise, rowid touches are sorted by `(table.index, rowid)` so reversed
/// or interleaved contiguous runs scan in one `BETWEEN` query, and sparse
/// rowids (such as secondary-index updates/deletes) read back in chunks of
/// [`ROWID_BATCH`] via `WHERE rowid IN (...)`.
fn net_changes(conn: &Connection, mut touched: Vec<Touch>) -> Result<Vec<RowChange>> {
    if touched.is_empty() {
        return Ok(Vec::new());
    }
    if touched.len() == 1 {
        let touch = &mut touched[0];
        let table = touch.table.clone();
        check_rowid_readable(&table)?;
        let mut statement = conn.prepare_cached(&table.select_by_key)?;
        let mut rows = match &touch.key {
            Key::Rowid(rowid) => statement.query([rowid])?,
            Key::PrimaryKey(values) => statement.query(params_from_iter(values))?,
        };
        return Ok(match change(touch, rows.next()?)? {
            Some(c) => vec![c],
            None => Vec::new(),
        });
    }
    if already_contiguous(&touched) {
        let mut by_key: BTreeMap<usize, CachedStatement<'_>> = BTreeMap::new();
        let mut by_range: BTreeMap<usize, CachedStatement<'_>> = BTreeMap::new();
        let mut changes = Vec::with_capacity(touched.len());
        let mut start = 0;
        while start < touched.len() {
            let end = run_end(&touched, start);
            let table = touched[start].table.clone();
            let run = &mut touched[start..end];
            if let (true, Key::Rowid(first), Key::Rowid(last)) =
                (run.len() > 1, &run[0].key, &run[run.len() - 1].key)
            {
                let statement = read_back(&mut by_range, conn, &table, &table.select_range)?;
                let mut rows = statement.query([*first, *last])?;
                let mut pending = run.iter_mut().peekable();
                while let Some(row) = rows.next()? {
                    let rowid: i64 = row.get(table.stored.names.len())?;
                    while let Some(touch) =
                        pending.next_if(|touch| matches!(touch.key, Key::Rowid(r) if r < rowid))
                    {
                        changes.extend(change(touch, None)?);
                    }
                    if let Some(touch) =
                        pending.next_if(|touch| matches!(touch.key, Key::Rowid(r) if r == rowid))
                    {
                        changes.extend(change(touch, Some(row))?);
                    }
                }
                for touch in pending {
                    changes.extend(change(touch, None)?);
                }
            } else {
                for touch in run {
                    let statement = read_back(&mut by_key, conn, &table, &table.select_by_key)?;
                    let mut rows = match &touch.key {
                        Key::Rowid(rowid) => statement.query([rowid])?,
                        Key::PrimaryKey(values) => statement.query(params_from_iter(values))?,
                    };
                    changes.extend(change(touch, rows.next()?)?);
                }
            }
            start = end;
        }
        changes.shrink_to_fit();
        return Ok(changes);
    }

    let mut slots: Vec<Option<RowChange>> = (0..touched.len()).map(|_| None).collect();
    let mut by_key: BTreeMap<usize, CachedStatement<'_>> = BTreeMap::new();
    let mut by_range: BTreeMap<usize, CachedStatement<'_>> = BTreeMap::new();
    let mut by_batch: BTreeMap<usize, CachedStatement<'_>> = BTreeMap::new();
    let mut by_rowid: Vec<(usize, i64, usize)> = Vec::new();

    for (pos, touch) in touched.iter_mut().enumerate() {
        match &touch.key {
            Key::Rowid(rowid) => by_rowid.push((touch.table.index, *rowid, pos)),
            Key::PrimaryKey(_) => {
                let table = touch.table.clone();
                let statement = read_back(&mut by_key, conn, &table, &table.select_by_key)?;
                let Key::PrimaryKey(values) = &touch.key else {
                    unreachable!();
                };
                let mut rows = statement.query(params_from_iter(values))?;
                slots[pos] = change(touch, rows.next()?)?;
            }
        }
    }

    by_rowid.sort_unstable_by_key(|&(table, rowid, _)| (table, rowid));

    let mut sparse: Vec<(i64, usize)> = Vec::new();
    let mut group_start = 0;
    while group_start < by_rowid.len() {
        let table_index = by_rowid[group_start].0;
        let mut group_end = group_start + 1;
        while group_end < by_rowid.len() && by_rowid[group_end].0 == table_index {
            group_end += 1;
        }
        let table = touched[by_rowid[group_start].2].table.clone();
        check_rowid_readable(&table)?;
        let group = &by_rowid[group_start..group_end];

        sparse.clear();
        let mut run_start = 0;
        while run_start < group.len() {
            let mut run_end = run_start + 1;
            while run_end < group.len()
                && group[run_end - 1].1.checked_add(1) == Some(group[run_end].1)
            {
                run_end += 1;
            }
            if run_end - run_start >= 2 {
                let first = group[run_start].1;
                let last = group[run_end - 1].1;
                let statement = read_back(&mut by_range, conn, &table, &table.select_range)?;
                let mut rows = statement.query([first, last])?;
                let mut pending = group[run_start..run_end].iter().peekable();
                while let Some(row) = rows.next()? {
                    let rowid: i64 = row.get(table.stored.names.len())?;
                    while let Some(&(_, _, pos)) = pending.next_if(|&&(_, r, _)| r < rowid) {
                        slots[pos] = change(&mut touched[pos], None)?;
                    }
                    if let Some(&(_, _, pos)) = pending.next_if(|&&(_, r, _)| r == rowid) {
                        slots[pos] = change(&mut touched[pos], Some(row))?;
                    }
                }
                for &(_, _, pos) in pending {
                    slots[pos] = change(&mut touched[pos], None)?;
                }
            } else {
                sparse.push((group[run_start].1, group[run_start].2));
            }
            run_start = run_end;
        }

        if sparse.len() < SPARSE_BATCH_THRESHOLD {
            for &(rowid, pos) in &sparse {
                let statement = read_back(&mut by_key, conn, &table, &table.select_by_key)?;
                let mut rows = statement.query([rowid])?;
                slots[pos] = change(&mut touched[pos], rows.next()?)?;
            }
        } else {
            let statement = read_back(&mut by_batch, conn, &table, table.select_batch_sql())?;
            for chunk in sparse.chunks(ROWID_BATCH) {
                let last = chunk[chunk.len() - 1].0;
                for (i, &(rowid, _)) in chunk.iter().enumerate() {
                    statement.raw_bind_parameter(i + 1, rowid)?;
                }
                for i in chunk.len()..ROWID_BATCH {
                    statement.raw_bind_parameter(i + 1, last)?;
                }
                let mut rows = statement.raw_query();
                let mut pending = chunk.iter().copied().peekable();
                while let Some(row) = rows.next()? {
                    let rowid: i64 = row.get(table.stored.names.len())?;
                    while let Some((_, pos)) = pending.next_if(|&(r, _)| r < rowid) {
                        slots[pos] = change(&mut touched[pos], None)?;
                    }
                    if let Some((_, pos)) = pending.next_if(|&(r, _)| r == rowid) {
                        slots[pos] = change(&mut touched[pos], Some(row))?;
                    }
                }
                for (_, pos) in pending {
                    slots[pos] = change(&mut touched[pos], None)?;
                }
            }
        }

        group_start = group_end;
    }
    drop(by_rowid);
    drop(sparse);

    let mut changes: Vec<RowChange> = slots.into_iter().flatten().collect();
    // The log retains the changes, so they keep no spare room.
    changes.shrink_to_fit();
    Ok(changes)
}

fn check_rowid_readable(table: &Table) -> Result<()> {
    if !table.without_rowid && table.rowid_name.is_none() {
        return Err(Error::Unsupported(format!(
            "table {} has columns named rowid, _rowid_ and oid, so its rowid cannot be read",
            table.name
        )));
    }
    Ok(())
}

/// A statement that reads `table`'s rows back, prepared once per commit.
fn read_back<'m, 'c>(
    statements: &'m mut BTreeMap<usize, CachedStatement<'c>>,
    conn: &'c Connection,
    table: &Table,
    sql: &str,
) -> Result<&'m mut CachedStatement<'c>> {
    check_rowid_readable(table)?;
    Ok(match statements.entry(table.index) {
        Entry::Occupied(entry) => entry.into_mut(),
        Entry::Vacant(entry) => entry.insert(conn.prepare_cached(sql)?),
    })
}

/// A touched row's net change, given the row as it now stands: `None` if
/// the transaction left it as it was.
fn change(
    touch: &mut Touch,
    current: Option<&rusqlite::Row<'_>>,
) -> rusqlite::Result<Option<RowChange>> {
    let table = &touch.table;
    let old_row = |values: Vec<Raw>| {
        Row::new(
            table.stored.clone(),
            values.into_iter().map(Raw::into_value).collect(),
        )
    };
    let new_row = |row: &rusqlite::Row<'_>| -> rusqlite::Result<Row> {
        let mut values = Vec::with_capacity(table.stored.names.len());
        for i in 0..table.stored.names.len() {
            values.push(owned(row.get_ref(i)?));
        }
        Ok(Row::new(table.stored.clone(), values))
    };
    let (op, old, new) = match (touch.first_old.take(), current) {
        (None, None) => return Ok(None),
        (Some(old), Some(new)) if unchanged(&old, new)? => return Ok(None),
        (None, Some(new)) => (Op::Insert, None, Some(new_row(new)?)),
        (Some(old), None) => (Op::Delete, Some(old_row(old)), None),
        (Some(old), Some(new)) => (Op::Update, Some(old_row(old)), Some(new_row(new)?)),
    };
    Ok(Some(RowChange {
        table: table.name.clone(),
        op,
        rowid: match touch.key {
            Key::Rowid(rowid) => Some(rowid),
            Key::PrimaryKey(_) => None,
        },
        old,
        new,
    }))
}

/// Whether a row read back holds exactly its old stored values.
fn unchanged(old: &[Raw], row: &rusqlite::Row<'_>) -> rusqlite::Result<bool> {
    for (i, value) in old.iter().enumerate() {
        if !value.same(row.get_ref(i)?) {
            return Ok(false);
        }
    }
    Ok(true)
}
