# SqLive

Live queries for SQLite. Every query returns its rows plus a **read set**: the tables,
columns, and key ranges the result depends on. Every committed write emits a
**commit event** listing the rows it changed, with old and new values.
`read_set.intersects(&event)` tells you which queries to re-run.

Use the [TypeScript SDK](packages) to expose named queries and mutations to
web clients, or use SqLive's read sets and commit events to build your own
subscription layer.

Every phase in [`PLAN.md`](PLAN.md) is built and tested. SqLive is young and its API
may change.

## Install

For Rust 1.89 or later, install [`sqlive-rs`](https://crates.io/crates/sqlive-rs).
The library name in Rust code is `sqlive`.

```console
cargo add sqlive-rs
```

The crate bundles SQLite built with `SQLITE_ENABLE_PREUPDATE_HOOK`. For Node.js,
`npm install @danthegoodman/sqlive` ([Node.js](#nodejs)).

On Linux, add this to your project's `.cargo/config.toml`:

```toml
[env]
LIBSQLITE3_FLAGS = "-DHAVE_FDATASYNC=1"
```

SQLite then commits with `fdatasync` in place of `fsync`, which halves the wait for
the drive once commits [overwrite the WAL](#writes). Commits stay as durable. The npm
package is built this way.

## Open a database

```rust
use sqlive::LiveDb;

let db = LiveDb::open("app.db")?;

db.write(|tx| {
    tx.execute_batch(
        "CREATE TABLE IF NOT EXISTS todos (
             id      INTEGER PRIMARY KEY,
             list_id INTEGER NOT NULL,
             title   TEXT NOT NULL,
             done    INTEGER NOT NULL DEFAULT 0
         );
         CREATE INDEX IF NOT EXISTS todos_by_list ON todos (list_id, id);",
    )
})?;
```

`LiveDb::open_with(path, Options::default().with_readers(8))` sets the VFS, the number
of pooled read connections (`readers`), how many events the log retains and how many
bytes of them (`log_capacity`, `log_bytes`), how many rows of one table an event lists
(`table_changes`), the busy timeout, and the WAL checkpoint threshold
(`checkpoint_pages`). SqLive puts the database in WAL mode with `synchronous = FULL`
and `PRAGMA foreign_keys = ON` on the writer connection, and keeps its version in a
`_sqlive_meta` table. The database must store text as UTF-8, SQLite's default: SqLive
compares text by its UTF-8 bytes, so `open` returns `Error::Unsupported` for a UTF-16
database. Dropping the `LiveDb` closes its writer last, so when no other connection has
the database open, SQLite checkpoints the WAL into the database file and deletes it.

## Write

`write` runs your closure inside a SQLite transaction and returns the closure's value
with the commit version.

```rust
let (todo_id, version) = db.write(|tx| {
    tx.execute(
        "INSERT INTO todos (list_id, title) VALUES (?1, ?2)",
        (5, "Buy milk"),
    )?;
    Ok(tx.last_insert_rowid())
})?;
```

- The closure receives a `rusqlite::Transaction`. Run any SQL; changes made by
  triggers and foreign-key cascades appear in the commit event.
- `write` owns `BEGIN` and `COMMIT`. Use `SAVEPOINT` for nested work.
- A transaction that touches more than `table_changes` rows of one table, 10,000 by
  default, publishes the table's name in place of its rows
  ([React to changes](#react-to-changes)).
- Return `Err` to roll back. A rolled-back transaction emits no event. Use
  `db.try_write(|tx| -> Result<T, MyError>)` when you want to roll back with your own
  error type without committing a version bump.
- SQLite can roll a transaction back on its own, after an I/O error or an
  `OR ROLLBACK` conflict, and run later statements each in a transaction of its own.
  SqLive refuses those commits, so `write` returns `Error::RolledBack` and publishes
  nothing, even when the closure returns `Ok`.
- If `COMMIT` reports an error, `write` checks whether the transaction took effect. If
  it did, `write` publishes the event and succeeds; otherwise it returns the error.
- Writes serialize on one writer connection. Keep closures short; they hold the write
  lock.
- Run `VACUUM` through `db.vacuum()`, since SQLite runs it outside a transaction.
- A closure may not touch `_sqlive_meta`, shadow it with a temp table or view, attach
  databases, or change `journal_mode`, `synchronous`, `locking_mode`, `query_only`,
  `writable_schema` or `schema_version`.
- `db.version()` is the latest version the log has reached.

## Query

```rust
const SQL: &str =
    "SELECT id, title, done FROM todos WHERE list_id = ?1 ORDER BY id DESC LIMIT 50";

struct Todo { id: i64, title: String, done: bool }

fn to_todo(row: &rusqlite::Row) -> rusqlite::Result<Todo> {
    Ok(Todo { id: row.get(0)?, title: row.get(1)?, done: row.get(2)? })
}

let todos = db.query(SQL, [5], to_todo)?;

todos.rows;      // Vec<Todo>
todos.version;   // commit version of the snapshot the query read
todos.read_set;  // todos[done, id, list_id, title] where list_id = 5 AND id >= 412
                 //   (412 = id of the 50th row)
todos.hash;      // ResultHash: a BLAKE3 digest of the column names and rows
```

Queries run on read-only connections, concurrently with writes (WAL mode).
`params` takes what rusqlite's do—arrays, tuples, slices, vectors, borrowed
`&ParamValues`, `params![...]`, or `named_params! { ":list": 5 }` (positional parameters
must match the statement's parameter count; omitted named parameters, including empty
`named_params! {}`, bind as `NULL`; a name without its prefix fails if the statement
uses it with two). A query may not run `PRAGMA`, `ATTACH`, `DETACH` or transaction
statements; pragma functions such as `pragma_table_info('todos')` work.

`db.snapshot()` runs several queries against one version. If an I/O error ends the
snapshot's read transaction, its queries return `Error::SnapshotEnded`; start a new
snapshot.

```rust
let snapshot = db.snapshot()?;
let lists = snapshot.query("SELECT id, name FROM lists", (), to_list)?;
let todos = snapshot.query(SQL, [5], to_todo)?;
assert_eq!(lists.version, todos.version);
```

A read set narrows each table to the rows the result depends on, when the query
lets it:

- Top-level `AND`ed `WHERE` terms that compare one column with a constant or bound
  parameter: `=`, `IN (...)`, `<`, `<=`, `>`, `>=`, `BETWEEN`, `IS`, `IS NULL`,
  `IS NOT NULL`. The constant converts by the column's affinity, and text compares
  under the column's collation, or an explicit `BINARY`, `NOCASE` or `RTRIM`.
- A `LIMIT` window: when the query orders by a column it returns and fills its
  `LIMIT`, rows past the last one in that order cannot change the result.
- Everything else leaves the table whole: `OR`, expressions over columns, subqueries,
  views, CTEs, compound selects, the nullable side of an outer join, and windows over
  `GROUP BY` or `DISTINCT`.

A read set names every table and column the query reads, through views, CTEs,
subqueries and joins. Some reads widen it:

- A join with `USING` or `NATURAL`, in the query or in a view it names, counts every
  column of each table the query opens, since SQLite matches the join columns without
  reporting them. Row filters still apply. If the query also opens a virtual table or
  a table-valued function, every commit intersects.
- A full-text (FTS5) table covers its shadow tables, which carry its changes, and its
  external content table, if it has one.
- Every commit intersects a read of `_sqlive_meta`; of SQLite's internal tables, such
  as `sqlite_sequence`; of a pragma function or `dbstat`, which report the database's
  own state; and of a virtual table whose rows SqLive cannot follow, such as
  `fts5vocab` or a full-text table whose content is a view.

## React to changes

`changes_since(v)` yields every commit event after version `v`, starting with events
already in the retained log. Commits that land between your query and your
subscription are therefore included. Iterating blocks until the next commit and ends
when the database closes; `try_next()` returns at once. A `v` that has not committed
yet is an `Error::FutureVersion`. The log retains its newest `log_capacity` events,
4,096 by default, within `log_bytes` bytes, 64 MiB by default; a stream that falls
behind them yields `Error::Lagged`.

```rust
let first = db.query(SQL, [5], to_todo)?;
push_to_clients(&first.rows);
let (mut read_set, mut hash) = (first.read_set, first.hash);

for event in db.changes_since(read_set.version())? {
    // Err(Lagged): the log no longer reaches back to this version.
    // Re-query and resubscribe.
    let event = event?;
    if read_set.intersects(&event) {
        let result = db.rerun(SQL, [5], hash, to_todo)?;
        if !result.unchanged {
            push_to_clients(&result.rows);
        }
        (read_set, hash) = (result.read_set, result.hash);
    }
}
```

A read set carries its snapshot version, and `intersects` returns false for events at
or below it, since the result already reflects them.

`intersects` can report a commit that leaves the rows the same, so `rerun` checks.
It runs the full query, as `query` does, and compares the result's hash with the one
you pass in. When they match, the result is `unchanged` and carries no rows, so you
have nothing to push. Its read set and hash still replace the old ones, because its
version is newer. Between runs you keep only the read set and the 32-byte hash.
`rerun` maps rows as it reads them and drops them if they are unchanged.

An event prints as:

```text
CommitEvent {
    version: 1043,
    schema_changed: false,
    changes: [
        RowChange { table: "todos", op: Insert, rowid: Some(519), old: None,
                    new: Some({id: 519, list_id: 5, title: 'Buy milk', done: 0}) },
    ],
    whole_tables: [],
}
```

An event lists at most `table_changes` rows of one table. A transaction that touches
more, as a backfill does, would otherwise hold every row's old and new values in
memory, so its event names the table in `whole_tables` and lists none of the table's
rows. `intersects` returns true for every read set that reads rows of a named table.
If you build state from events, read a named table again in a snapshot, keep
following the stream, and skip that table's rows in events at or below the
snapshot's version. To list every row, set `table_changes` to `usize::MAX`. An event
still names a `WITHOUT ROWID` table whole when its key repeats a column under so many
collations that SQLite reports the table's old values wrong.

## Many live queries

With many live queries, you could call `intersects` on every read set for every
commit, but `ReadSetIndex` does that bookkeeping for you. Store each query's read set
under a key you choose, such as a subscription id, and `affected(&event)` returns the
keys whose queries the commit may change. It looks them up by the read sets'
constraints instead of testing each one: with 100,000 subscriptions it handles about
115,000 events a second, against 112 for calling `intersects` on each, and a larger
event costs in proportion to its changes and the read sets each one reaches
([Performance](#performance)).

One stream of changes then serves every query:

```rust
let mut index: ReadSetIndex<SubId> = ReadSetIndex::new();
let mut hashes: BTreeMap<SubId, ResultHash> = BTreeMap::new();

let result = db.query(SQL, [5], to_todo)?;
push_to_clients(sub_id, &result.rows);
index.insert(sub_id, result.read_set);
hashes.insert(sub_id, result.hash);

for event in db.changes_since(result.version)? {
    let event = event?;                        // on Err(Lagged), re-run every query
    let hits: Vec<SubId> = index.affected(&event).collect();
    for sub_id in hits {
        let result = rerun(sub_id, hashes[&sub_id])?; // app code: db.rerun(...)
        if !result.unchanged {
            push_to_clients(sub_id, &result.rows);
        }
        index.insert(sub_id, result.read_set); // replaces the old read set
        hashes.insert(sub_id, result.hash);
    }
}
```

- `insert` replaces a key's read set. `remove` drops it when the client leaves.
- The index shares a template for read sets with the same tables, columns and
  filter structure, including read sets restored from bytes. Each entry keeps
  its own version and typed filter values. Matching checks those values directly.
  The last removal frees the template. This is local to the index and requires
  no SQL text or changes to the saved format.
- Use `contains_key` to check membership or `get_owned` to get a copy. The
  borrowed Rust `get` keeps an expanded copy in the index until that entry is
  replaced or removed.
- A query added while the loop runs can execute `db.query(...)` outside the loop's lock
  and then, once the lock is held, call `db.intersects_since(&result.read_set, followed)`
  when the follower has already moved past `result.version` (re-querying only if an
  intervening commit intersects or the log lagged). The [chat example](#example-live-chat)
  uses this pattern so concurrent joins do not serialize behind SQLite query execution.

To index read sets yourself, first check `ReadSet::every_commit()`: when it is set,
every commit intersects. Then read each table's `filter()` from `ReadSet::tables()`:
`Filter::All`, `Filter::One`, or `Filter::AnyOf` (or call `Filter::conjunctions()`) of
`Constraint { column, collation, condition }`. `Constraint::matches(row)` applies
SQLite's comparison rules (storage class, collation, `NULL` handling) for you. An
update counts when it changes a column the table's `columns()` list, or any column
when `every_column()` is set. A table in an event's `whole_tables` affects each read
set whose `reads_rows_of(table)` is true.

## Save and restore read sets

Save a read set alongside a cached result to resume watching it in another
process. Rust and Node.js share the same versioned binary format.

```rust
let bytes = result.read_set.to_bytes();

// Later, with the same database, query and parameters
let restored = sqlive::ReadSet::from_bytes(&bytes)?;
let mut changes = db.changes_since(restored.version())?;
index.insert(sub_id, restored);
```

The bytes preserve the snapshot version, tables, columns, typed bounds,
collations and `LIMIT` windows. Keep them in trusted storage. They can contain
parameter values and data from the last row of a window. The checksum detects
accidental damage. Invalid bytes or an unknown format version return
`Error::InvalidReadSet`. Discard that entry and run the query again. A release that
makes read sets record more raises the format version, so sets saved before it fail
this way.

Save the result or its hash separately. To resume, account for **every commit**
since the query ran. If you already checked later commits, save the last version
you checked together with the read set and follow from that version. For example,
a query run at version 10 can resume at 12 if commits 11 and 12 both missed it.
If the stream reports `Lagged`, re-run the query and use its new read set.

## Send commits to independent gateways

A SQLite writer can send the same commit to several WebSocket gateways.
Each gateway restores its own subscribers' read sets and decides which
queries need a refresh without opening SQLite.

```rust
// Writer, for each CommitEvent from the change stream
let bytes = event.to_bytes();

// Gateway, after checking the database identity and version sequence
let received = sqlive::CommitEvent::from_bytes(&bytes)?;
let affected: Vec<_> = index.affected(&received).collect();
```

Rust and Node.js share the versioned encoding. It includes the version,
schema and whole-table invalidations, rowids and both sides of row changes.
Keep it private. Old and new values can include columns no client may read.
On `Error::InvalidCommitEvent` or a missing version, replay the gap or refresh
the affected database's subscriptions. SqLive's own log lives in memory.

[Scaling WebSocket gateways](docs/gateways.md) shows how to join a live
stream from a cached snapshot, fan out commits and handle retries.

## TypeScript SDK

The [server SDK](packages/server) runs named queries in a read snapshot and
mutations in a write transaction. It exposes a Fetch handler and a Node adapter
for HTTP and WebSocket subscriptions. The [browser client](packages/client)
infers its types from the app through a type-only import. The
[chat server](packages/example/app.ts) uses Zod schemas for argument
validation. Clients send the schema inputs and handlers receive the parsed
values, including defaults. Zod is optional.

Trusted workers can call these operations locally. `app.evaluate(name, args,
request)` returns data, version and native read sets. `await app.mutate(name,
args, request)` returns data and the committed version. Both use the same
argument validation and handlers as HTTP.

```ts
import { createClient } from '@danthegoodman/sqlive-client'
import type { ChatApi } from './app.js'

const client = createClient<ChatApi>({ url: location.origin })
const stop = client.subscribe('recent', { room: 7 }, messages => {
  console.log(messages.map(m => m.body))
}, console.error)
await client.mutate('post', { room: 7, body: 'Hello' })
```

The [three chat demos](packages/example/README.md) share one typed app.
[Live chat](packages/example/README.md#live-chat) keeps SQLite open.
[Cached chat](packages/example/cache/README.md) lets the worker sleep between
bursts while a trusted gateway holds active results in memory and encrypts
snapshots for files or S3. [Gateway encryption](packages/example/encrypted/README.md)
shows a fresh gateway decrypting a saved snapshot and restoring a WebSocket
subscription without waking SQLite.

See the [SDK guide](packages/README.md) for shared client and server types and
the [benchmarks](packages/bench/README.md) for worker and storage costs.

## Node.js

The `@danthegoodman/sqlive` npm package binds this library through napi-rs, with prebuilt addons for
Linux x64 and arm64 (glibc 2.34 or later, or musl), macOS arm64 and Windows x64, on
Node.js 22 or later. It keeps the guarantees below, and its
[README](crates/node/README.md) documents the API.

```js
import { LiveDb } from '@danthegoodman/sqlive'

const db = new LiveDb('app.db')
await db.write((tx) => tx.exec('CREATE TABLE IF NOT EXISTS todos (id INTEGER PRIMARY KEY, list_id INTEGER, title TEXT)'))

for await (const { rows } of db.subscribe('SELECT id, title FROM todos WHERE list_id = ? ORDER BY id DESC LIMIT 50', [5])) {
  render(rows) // the current rows, then each result whose rows changed
}

// Elsewhere:
await db.write((tx) => tx.run('INSERT INTO todos (list_id, title) VALUES (?, ?)', [5, 'Buy milk']))
```

- **Reads run on the calling thread.** `db.query(sql, params)` returns `{ rows, version,
  readSet, hash }`, and `db.rerun(sql, params, hash)` reports `unchanged`, as in Rust.
  A query reads pages already in memory, so handing it to a thread would cost more
  than running it. `queryAsync` runs one on libuv's thread pool, for queries long
  enough to stall the event loop.
- **Writes commit on a writer thread.** `await db.write((tx) => …)` runs the callback
  on the calling thread, where each `tx.run` costs microseconds, then commits on the
  database's writer thread, so the event loop runs while the drive syncs. The
  callback may be `async`; its transaction stays open across awaits.
  `db.writeSync` commits on the calling thread.
- **Live queries.** `db.subscribe` keeps one `ReadSetIndex` and one change stream per
  database, re-runs the subscriptions each commit affects, and yields only results
  whose rows changed. `db.changesSince(version)` is an async iterator of commit
  events, and `ReadSetIndex` is there for apps that run the loop themselves.
- **Values.** Integers are numbers, and an integer past 53 bits throws a `RangeError`
  unless the database opens with `safeIntegers: true`, which reads every integer as a
  `bigint`. Blobs are `Buffer`s. Errors carry SQLite's code names, such as
  `SQLITE_CONSTRAINT_UNIQUE`, or `ERR_SQLIVE_*` codes such as `ERR_SQLIVE_LAGGED`.

## Guarantees

- **Complete:** every committed row change made through `write` appears in its
  transaction's event, as a row or under the table's name in `whole_tables`.
  Versions have no gaps.
- **Net:** each event lists one change per row: the first old value and the final new
  value.
- **Conservative:** `intersects` returns false only when a change cannot affect what
  SQL determines of the result. It may return true for a change that leaves the result
  the same. Where SQL leaves a result open, a fresh run can differ with no intersecting
  event: the order of rows without a complete `ORDER BY`; the rows a `LIMIT` keeps
  without one; a bare column in an aggregate query, which SQLite takes from a row of
  its choosing, as it takes a group's value where a collation makes different values
  equal; the order in which `group_concat` joins its rows; functions that read the clock
  or draw random numbers; and an error from a row the filter leaves out, since SQLite
  may evaluate the failing term first.
- **Failed queries:** a query that fails returns no read set. If a commit could mend it,
  run it again after every commit.
- **Hashes:** a `ResultHash` covers the result's column names, then each row in order,
  and each value in it with its storage class (reals by their bits). Any difference in
  a column name, a value, a storage class, the row order or the row count changes it.
  The same result hashes the same in every process, so a client can keep the hash, as
  it would an ETag: `to_string()` writes 64 hex digits and `ResultHash::from_hex`
  reads them back, while `as_bytes` and `from_bytes` give the raw 32 bytes. The hash
  covers every column the query returns, including any your mapping ignores. SQLite
  may rename an unnamed expression, such as `count(*)`, between releases, so name
  computed columns with `AS` to keep their hashes stable. A query without a complete
  `ORDER BY` can return the same rows in another order, which counts as a change.
- **Bounded:** an event holds at most `table_changes` rows of each table. The log holds
  at most `log_capacity` events and `log_bytes` bytes of them, and always its newest
  event, whatever its size.
- **Durable:** a published event's transaction survives a crash. A commit that
  reported an error can still reappear after a crash, without an event; streams from
  before it lag.
- **Uncertain outcomes:** when SqLive cannot tell whether a transaction took effect,
  every open stream lags and the next event sets `schema_changed`.
- **Schema:** DDL and `db.vacuum()` set `schema_changed` and leave `changes` empty;
  reload what you hold. `intersects` returns true for every read set. A write that runs
  both table DDL and `ROLLBACK TO` counts as DDL. If `vacuum` fails, it may still have
  renumbered rowids, so every open stream lags and the next write, or the next open,
  sets `schema_changed`.
- **Rows:** a `RowChange` carries the row's stored columns, before and after, plus its
  rowid (`None` for a `WITHOUT ROWID` table, whose key identifies it). `VIRTUAL`
  generated columns are left out. Text that is not valid UTF-8 appears lossily
  converted, though changes to it are still detected exactly.
- **Restarts:** the retained log lives in memory. After a restart, `changes_since(v)`
  for any `v` below the version at open yields `Lagged`. A [saved read set](#save-and-restore-read-sets)
  checked through the version at open can resume from there. If you missed commits,
  pass the hash a client holds to `rerun` to avoid sending unchanged rows.
- **Scope:** SqLive sees writes made through `write` on this `LiveDb`. Route every
  write through it. During a blue/green deploy, move writes to the new process in one
  step: each process learns of the other's commits only at its own next write or
  query, and then lags every open stream.

## How it works

- The **preupdate hook** on the writer connection records each touched row, with its
  old values the first time, up to `table_changes` rows of a table. Before `COMMIT`,
  `write` reads those rows back to compute net changes, reading a run of consecutive
  rowids in one range scan, then publishes the event once the commit succeeds.
- A snapshot can see a commit a moment before its event is published. It then waits
  for the publish, so `changes_since(result.version)` always succeeds.
- The **authorizer** reports every table and column a query reads, through views,
  subqueries, and CTEs. It hears nothing of the columns a `USING` or `NATURAL` join
  matches, so a query that joins that way takes its tables from the b-trees its
  bytecode opens. A SQL parser plans constraints from the `WHERE` clause and a
  `LIMIT` window. Each reader keeps these reads, the plan and the prepared statement
  by SQL text until the schema changes, so a repeated query binds its parameters,
  steps, and adds a bound from the window's last row.
- `intersects` checks whether an event's old or new row satisfies a read set's
  constraints, using SQLite's comparison rules.
- BLAKE3 hashes each result's column names and rows as the rows stream out of
  SQLite, in buffered blocks so it can hash several chunks at once.

## Performance

Measured on an Intel Core Ultra 9 285 (24 cores) with a Micron 2 TB NVMe drive
(ext4), Linux 7.0, Rust 1.98.0, and the SQLite that rusqlite 0.41 bundles. Databases
live on the drive unless noted, since every commit waits for it to sync.

```console
cargo run --release -p sqlive-bench [writes|queries|index|ranges|scaling|memory|restored]
cargo build --release -p chat-example
target/release/chat-load [ROOMS] [VIEWERS] [POSTS_PER_SECOND] [SECONDS]
```

### Writes

Each workload runs through `LiveDb::write` and through plain rusqlite with the same
settings, WAL and `synchronous = FULL`. Rows are chat rows with a 60-byte body.

| Workload | SqLive commits/s | SqLive rows/s | rusqlite rows/s | SqLive / rusqlite |
| --- | ---: | ---: | ---: | ---: |
| Insert 1 row per commit | 350 | 350 | 315 | 1.11 |
| Insert 1,000 rows per commit | 212 | 212,028 | 231,118 | 0.92 |
| Update 1,000 rows per commit | 349 | 349,398 | 401,845 | 0.87 |
| Delete 1,000 rows per commit | 294 | 293,978 | 312,086 | 0.94 |

Every commit waits for the drive to sync, so the drive sets the pace and the ratios
move between runs: across three runs they ranged from 0.80 to 1.11. A sync takes about
4 ms while the WAL grows, since the drive also flushes the file's new size. After the
first checkpoint, commits overwrite the WAL from its start and a sync takes about 2 ms.
Both sides build SQLite with [`HAVE_FDATASYNC`](#install); without it, every sync takes
4 ms.

With the databases on tmpfs (`SQLIVE_BENCH_DIR`), where a sync costs nothing, what
SqLive itself adds shows:

| Workload on tmpfs | SqLive commits/s | SqLive rows/s | rusqlite rows/s | SqLive / rusqlite |
| --- | ---: | ---: | ---: | ---: |
| Insert 1 row per commit | 58,357 | 58,357 | 150,333 | 0.39 |
| Insert 1,000 rows per commit | 1,005 | 1,004,689 | 1,661,432 | 0.60 |
| Update 1,000 rows per commit | 1,564 | 1,564,467 | 8,774,701 | 0.18 |
| Delete 1,000 rows per commit | 1,563 | 1,563,341 | 2,723,263 | 0.57 |

A commit adds about 10 µs: SqLive reads and bumps its version row, which writes one
more page to the WAL, checks the schema cookie, and publishes the event. Each touched
row adds 0.3–0.5 µs: the preupdate hook copies its old values, `write` reads it back
before `COMMIT` to compute its net change, reading a run of consecutive rowids in one
range scan, and SqLive builds the event's rows.

### Queries

The chat query, `SELECT * FROM chats WHERE room = ?1 ORDER BY created_at DESC LIMIT
10`, over 10,000 rooms of 12 chats, mapping each row to a tuple. 50,000 queries per
run. The rusqlite runs use `prepare_cached`, except where noted.

The 10.8 MB database is hot: the fill has just written it, so every page is in
memory. Each connection's SQLite page cache holds 2 MB, and of the 25 pages a chat
query fetches, 23.4 come from that cache and 1.7 from the OS page cache. These tables
measure CPU time; the last one reads from the drive.

| Query | SqLive µs | SqLive queries/s | rusqlite µs | rusqlite queries/s |
| --- | ---: | ---: | ---: | ---: |
| `query`, 1 thread | 6.3 | 158,796 | 6.5 | 153,349 |
| `rerun`, unchanged, 1 thread | 6.3 | 158,930 | | |
| 1 thread, rusqlite holding its statement | | | 3.6 | 277,463 |
| `query`, 8 threads | | 703,957 | | 59,913 |
| `query`, 8 threads, memory statistics off | | 962,398 | | 951,187 |

rusqlite's statement cache clears a statement's bindings when it takes the statement
back, and SQLite then prepares this query again on its next run, since planning
looked at its parameter. SqLive keeps each query's statement on its reader
connection and skips that. Against rusqlite holding its own statement, SqLive's extra
2.7 µs per query buys the snapshot's version and schema checks, the read set with its
constraints and window bound, and the result hash. An unchanged `rerun` costs the same
as `query`; it saves the push, not the query.

SQLite keeps memory statistics by default, and they take one global mutex on every
allocation, in every connection. Preparing a statement allocates heavily, so eight
threads of plain rusqlite run slower than one. SqLive allocates little per query, and
turning the statistics off before SQLite starts, as the chat example's `main` does,
still lets eight threads run a third more queries:

```rust
// SAFETY: before any connection opens.
unsafe {
    sqlive::rusqlite::ffi::sqlite3_config(sqlive::rusqlite::ffi::SQLITE_CONFIG_MEMSTATUS, 0);
}
```

This turns off `sqlite3_memory_used` and the soft heap limit, which rely on those
statistics.

| Full scan of 120,000 rows | SqLive rows/s | rusqlite rows/s |
| --- | ---: | ---: |
| `SELECT * FROM chats` | 4.8–5.7 million | 6.6–8.8 million |

The ranges span runs. Hashing every value and building the read set cost about a
third of plain rusqlite's scan rate.

With the OS page cache emptied first, fresh connections read each page from the
drive the first time a query needs it:

| OS page cache emptied first | SqLive µs | rusqlite µs |
| --- | ---: | ---: |
| `query`, first of each room, 1 thread | 12.6–13.0 | 13.4–15.5 |

The drive adds about 7 µs to each query, and SqLive's own cost stays the same. These
10,000 queries read each of the database's 2,648 pages once; a database larger than
memory reads more per query. On tmpfs the pages stay in memory, so this row measures
the drive only when the database lives on one.

### Finding affected subscriptions

`ReadSetIndex::affected` against testing every read set with `intersects`, for 100,000
subscriptions to the chat query over 10,000 rooms, ten per room. Each of 2,000 events
inserts one chat into one room, which affects that room's ten subscriptions.

| Method | Events per second | Affected per event |
| --- | ---: | ---: |
| `ReadSetIndex::affected` | 114,812 | 10 |
| `intersects` on every read set | 112 | 10 |

Building the 100,000 read sets, one query each, took 0.55 s.

A transaction that inserts a chat into each of many rooms publishes one event.
`affected` checks each change against the read sets that change reaches, here the
ten of its room, so the cost per change stays level:

| Changes in one event | µs per event | µs per change | Affected per event |
| ---: | ---: | ---: | ---: |
| 1 | 8.6 | 8.6 | 10 |
| 100 | 849 | 8.5 | 1,000 |
| 1,000 | 8,167 | 8.2 | 10,000 |
| 5,000 | 41,015 | 8.2 | 50,000 |

A change reaches a read set through one or more equalities or a range. A full
scan checks the changes to its table until one affects it.

### Compound filters and large updates

For `WHERE tenant = ?1 AND room = ?2`, the index uses both values. A write
to one room can skip other rooms in the same tenant. The index checks the
full filter for each candidate, respecting each comparison's collation. Missing
columns, lossy text and large values in later columns can widen the lookup.
An `IN` list can supply the initial keys. The index avoids multiplying
registrations across lists.

The Rust `scaling` benchmark puts 100,000 subscriptions in one tenant with
10,000 rooms and checks exactly which subscriptions match each insert.
It also measures batches of changes that reach the same subscribers. When
subscribers read the same columns, the index can share the work of checking
which columns changed. Times are medians of three release runs on tmpfs,
pinned to one core. Both versions ran the same benchmark.

| Workload | At `e388028` (µs) | Now (µs) |
| --- | ---: | ---: |
| Match 10 subscriptions, tenant first | 2,125 | 0.442 |
| Match 10 subscriptions, room first | 0.414 | 0.376 |
| Match 972 inserts to 10,000 subscribers | 17,787 | 154.4 |
| Match 1,100 updates to an unwatched column for 10,000 subscribers | 485,971 | 81.4 |
| Check one update against 512 watched columns | 518.1 | 2.575 |
| Run a new SQL text with 500 tables in the schema | 85.9 | 4.797 |
| Run a cached query with 2,000 named parameters | 15,597 | 182.9 |

The Node `scaling` benchmark includes a full commit, finding the ten affected
keys, running those ten queries and replacing their read sets. Each run
measures 256 commits after 64 warmups, with WAL and `synchronous = FULL`.
The table gives the median of three runs. Waiting for the commit accounts
for most of the remaining time on the NVMe drive.

| Storage and predicate order | At `e388028` (µs/commit) | Now (µs/commit) |
| --- | ---: | ---: |
| NVMe, tenant first | 11,667.9 | 4,365.9 |
| NVMe, room first | 4,383.1 | 4,378.4 |
| tmpfs, tenant first | 6,290.6 | 61.7 |
| tmpfs, room first | 61.6 | 59.6 |

Before template sharing, the index and read sets used 235 bytes
per subscription for both predicate orders. At `e388028` they used 232 bytes
with tenant first and 237 bytes with room first.

### Time windows

When the index uses a range on `ts`, it combines bounds on that column under
the same collation. Both `ts >= ?1 AND ts < ?2` and `ts BETWEEN ?1 AND ?2` use
the interval tree. A new timestamp above all the windows can skip the entire
tree. The full filter still checks whether each endpoint is inclusive.

`sqlive-bench ranges` follows disjoint windows, alternating commits that put
each row in a different window with commits that fall beyond every window.
It checks the exact subscription keys, re-runs affected queries, and replaces
their read sets. Each run inserts 400 rows and measures the average time per
commit, including the write. These are the medians of three runs with
`ts >= ?1 AND ts < ?2`, using the same benchmark on `9fec683` and after the change.

| Storage | Windows | Rows per commit | Before | With both bounds indexed |
| --- | ---: | ---: | ---: | ---: |
| tmpfs | 10,000 | 1 | 179 µs | 13.7 µs |
| tmpfs | 100,000 | 1 | 3.91 ms | 12.1 µs |
| NVMe | 100,000 | 1 | 8.88 ms | 4.25 ms |
| NVMe | 100,000 | 20 | 80.3 ms | 4.49 ms |

The one-time cost of querying and indexing 100,000 half-open windows on
tmpfs rose from 134 ms to 145 ms. On disk, one durable commit still takes
about 4 ms, so the speedup is larger when several rows share that commit.

### Memory

The `restored` benchmark measures a million distinct subscriptions for
`SELECT id, body FROM messages WHERE user_id = ?`. Each user has a unique
integer ID. Each read set is serialized and independently decoded before
insertion. The benchmark verifies that a write reaches exactly one user.
With `u32` keys the Rust index used **144 bytes per user**, down from 471
at `c1d0ccd`. This excludes result rows, sockets and the serialized bytes.
The Node version reports process RSS growth with numeric keys, which
includes allocator and runtime overhead.

The `memory` benchmark measures 100,000 chat subscriptions across 10,000
rooms. It uses a counting allocator for Rust and `sqlite3_memory_used` for
SQLite.

| Held | Count | Rust heap | Per item |
| --- | ---: | ---: | ---: |
| Chat-query read sets, held alone | 100,000 | 16.8 MiB | 176 bytes |
| Chat-query read sets in a `ReadSetIndex` | 100,000 | 12.1 MiB | 126 bytes |
| Retained events, each inserting one chat | 4,096 | 1.6 MiB | 404 bytes |

SQLite's own heap, page caches included, held 4.2 MiB. A result hash adds 32 bytes per
subscription.

Bulk writes are where events grow. One transaction inserts 200,000 chats, and three
more update every one of them:

| Options | Peak Rust heap | Left in the log |
| --- | ---: | ---: |
| Default (10,000 rows of a table in an event, 64 MiB of events) | 2.7 MiB | 4 events, under 1 KiB |
| Every row listed (`table_changes: usize::MAX`) | 197.1 MiB | 91.6 MiB |
| Every row listed and no log budget (`log_bytes: usize::MAX`) | 344.4 MiB | 330.4 MiB |

With the defaults, each of the four events names `chats` in `whole_tables`. With every
row listed, an update's event takes 91.6 MiB, and the log keeps it, as its newest event,
though it passes the 64 MiB budget. The cap counts rows, so an app whose rows are
large sets a lower one.

### Chat server under load

`chat-load` starts the release build of the [chat example](#example-live-chat), opens
live streams spread across rooms, posts chats at a fixed rate over 16 keep-alive
connections, and times each chat from its post to its arrival at every viewer of its
room. The server and the load generator share the machine.

| Rooms × viewers each | Posts/s | Delivered | Delivery p50 | p90 | p99 | Server RSS | Server CPU |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1,000 × 10 | 100 | 30,000 of 30,000 | 3.5 ms | 5.7 ms | 7.5 ms | 227 MB | 50% of a core |
| 10 × 1,000 | 50 | 1,500,000 of 1,500,000 | 6.2 ms | 8.6 ms | 11.1 ms | 230 MB | 182% of a core |
| 1,000 × 1 | 400 asked, 382 reached | 6,000 of 6,000 | 39.9 ms | 47.3 ms | 82.7 ms | 51 MB | 33% of a core |

- Delivery takes about one commit: at 100 posts per second, a post takes 3.0 ms at the
  median.
- 10,000 viewers joined in 1.1 s, about 9,300 per second, and each held about 20 KB of
  server memory, most of it connection buffers.
- Posts top out at about 380 per second, the drive's sync rate for single-row commits.
  Asked for more, posts queue, and delivery waits behind them. Batching several posts
  into one commit would raise the ceiling.
- Every commit changes every room's counters, so each viewer gets its counters at
  most twice a second. Sending them on every change took 8.5 cores at 100 posts per
  second with 10,000 viewers, about a million stats events a second.

### Node.js against Rust

`npm run bench` in `crates/node` runs `sqlive-bench`'s workloads through the Node
binding, on Node.js 24.18.0. Both ran back to back on the machine above.

| Chat query, 1 thread | Rust µs | Node µs | `node:sqlite` µs |
| --- | ---: | ---: | ---: |
| `query` | 6.1 | 7.9 | 6.0 |
| `rerun`, unchanged | 6.1 | 7.7 | |

A query costs 1.8 µs more from Node: about 1.4 µs for the call itself (crossing into
the addon, converting the parameters, and handing back the result and its read set)
and 15 ns for each value. The rows cross packed: numbers in a reused buffer, text in a
few shared strings that JavaScript slices, and one constructor per column list builds
the objects. Against `node:sqlite`, which returns rows alone, the 1.9 µs buys the read
set and the hash.

| Throughput | Rust | Node | `node:sqlite` |
| --- | ---: | ---: | ---: |
| Full scan of 120,000 rows, rows/s | 4,972,937 | 3,639,995 | 3,094,914 |
| Chat queries on 8 threads, queries/s | 674,662 | 200,820 | |
| `affected` over 100,000 read sets, events/s | 124,673 | 107,560 | |

Node's eight threads are `queryAsync` calls on a pool of eight, 64 in flight. Each
call costs the JavaScript thread about 5 µs to schedule and convert, so the thread
pool suits queries that run longer than that. Building the 100,000 read sets took
0.83 s, against 0.56 s in Rust.

| Writes on the drive, rows/s | Rust | Node `write` | Node `writeSync` |
| --- | ---: | ---: | ---: |
| Insert 1 row per commit | 350 | 334 | 352 |
| Insert 1,000 rows per commit | 212,028 | 160,520 | 178,332 |
| Update 1,000 rows per commit | 349,398 | 332,315 | 349,422 |
| Delete 1,000 rows per commit | 293,978 | 273,489 | 298,975 |

| Writes on tmpfs, rows/s | Rust | Node `write` | Node `writeSync` |
| --- | ---: | ---: | ---: |
| Insert 1 row per commit | 58,820 | 31,596 | 66,739 |
| Insert 1,000 rows per commit | 1,026,990 | 465,027 | 559,058 |
| Update 1,000 rows per commit | 1,628,531 | 1,522,088 | 1,769,155 |
| Delete 1,000 rows per commit | 1,648,565 | 1,421,712 | 1,628,857 |

On the drive, syncs set the pace in both. On tmpfs, `write` adds about 16 µs to a
commit, for the hops to the writer thread and back, and each `tx.run` costs about
0.8 µs more than a Rust statement, for the call and its SQL text and parameters.

While 1,000 single-row commits ran back to back on the drive, a 1 ms timer measured
how long the event loop stalled:

| Commits by | Timer ticks | Gap p50 | p99 | Max |
| --- | ---: | ---: | ---: | ---: |
| `write` | 2,733 | 1.09 ms | 1.69 ms | 2.15 ms |
| `writeSync` | 999 | 2.10 ms | 4.95 ms | 9.88 ms |

`write` leaves the loop free while the drive syncs; `writeSync` holds it for each
sync.

## Example: live chat

```console
cargo run -p chat-example
```

Open <http://127.0.0.1:3000>, enter a room id and your name, and post. Chats persist in
`chat.db` (set `CHAT_DB` to move it, and `CHAT_ADDR` to listen elsewhere).

Each room shows the result of one live query:

```sql
SELECT * FROM chats WHERE room = ?1 ORDER BY created_at DESC LIMIT 10
```

so the page lists only the ten newest chats, and each new chat pushes the oldest off.
Below the list, the page shows the query's read set and three counters, updated at
most twice a second: re-runs, unchanged re-runs and skips. Post in one room while another room is open in a second
tab: the posting room's list updates and its re-runs count rises, while the other
room's list stays put and its skips count rises.

![Two rooms: a chat posted to lobby re-runs its query, while kitchen skips it](examples/chat/screenshot.png)

The server keeps one `ReadSetIndex` of the open rooms' read sets. A follower thread
reads `db.changes()`, asks the index which rooms each commit affects, and re-runs
those rooms' queries with `rerun`. When the rows changed, it pushes them to the room's
viewers over server-sent events (`GET /rooms/{room}/live`). A room keeps only the
version and hash of the rows its viewers hold, and each viewer holds at most one
unsent result: a newer one replaces it. If the follower falls behind the log, it
re-runs every room. `POST /rooms/{room}/chats` writes a chat.

Each result event's id is its rows' hash. A browser that reconnects, as after a
deploy, sends that id back as `Last-Event-ID`, and the server sends the room's rows
only once they differ from it. On Ctrl-C or SIGTERM the server ends every live stream,
so browsers reconnect at once, and then exits.

## Development

```console
cargo test --workspace
cargo run --release -p sqlive-sim [-- SEED] [--seeds N]
scripts/mutants
cargo run --release -p sqlive-bench [writes|queries|index|ranges|scaling|memory|restored]

cd crates/node
npm ci && npm run build
npm test
npm run bench [-- writes|queries|index|scaling]
node --expose-gc bench/bench.mjs restored
```

The simulator runs SQLite on a deterministic in-memory VFS with injected faults and
crashes, and checks live results against fresh queries. See `PLAN.md` for the testing
strategy. The Node tests check subscriptions, events and the index against SQLite
itself, through `node:sqlite`.

## Releases

Once CI passes on the tip of `main`, the [release workflow](.github/workflows/release.yml)
checks each product against its last release tag. The original `vX.Y.Z` tags
provide the starting point for the Rust crate and native bindings. The
[first SDK release](packages/README.md#release-setup) seeds the SDK tags.

| Change | Release tags |
| --- | --- |
| Rust engine or a dependency it builds | `rust-vX.Y.Z` and `node-vX.Y.Z` |
| Node binding, native build or Node-only dependency | `node-vX.Y.Z` |
| TypeScript server or client | `server-vX.Y.Z` or `client-vX.Y.Z` respectively |
| Shared wire protocol | `protocol-vX.Y.Z`, `client-vX.Y.Z` and `server-vX.Y.Z` |
| Only docs, tests, benchmarks, examples or CI | None |

The Node package and all six platform packages share one npm version. The
private Cargo binding uses the engine's workspace version. CI still tests
the entire workspace and publishes only the addons that passed those tests.

- A push bumps the patch by default. Use a standalone `#minor` or `#major` in a
  commit touching the product since its last release to request a larger bump.
  `#major` takes precedence.
- A breaking change such as `feat!:` or a `BREAKING CHANGE:` footer bumps the minor
  before 1.0 and the major thereafter, unless a marker overrides it.
- Put `[skip release]` in the tip commit to skip that push. The **Release** workflow
  can also run manually on `main` with a bump override.

Both crates.io and npm trust `danthegoodman1/sqlive` and `release.yml` through
GitHub Actions OIDC. Only the publish job can request credentials or push a
version commit to `main`. It records the version before publishing. If publication
stops partway, rerun the workflow before the next push to resume that version and
skip packages already published.

## License

SqLive is available under the [MIT license](LICENSE-MIT) or the
[Apache License, Version 2.0](LICENSE-APACHE), at your option.
