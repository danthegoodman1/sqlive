# Review & Improvement Plan

## Overarching Goal

Address the highest-leverage correctness, memory-safety, performance, and API/architecture findings from a full review of SqLive (`crates/live`, `crates/node`, `crates/sim`, and `examples/chat`).

Specifically:

1. Close every verified violation of SqLive's guarantees (read-set under-reporting, metadata shadowing, premature stream close, cross-platform numeric affinity drift) and eliminate an `unsafe` out-of-bounds read in the Node.js binding.
2. Cut `ReadSet` and `ReadSetIndex` memory footprint (~2.5–3x), speed up `affected` and eliminate its `O(N)` degradation on two-sided ranges, and trim query/write hot-path overhead and cache-eviction cliffs.
3. Simplify and strengthen the Rust and Node.js public APIs, eliminate duplicated/hand-rolled binding code across crates, and remove the lock-held-during-query footgun for concurrent live subscriptions.

Non-goals: multi-process writers without lag, `ATTACH`ed databases, custom SQLite builds, async Rust runtime dependencies in `crates/live`, or client transport layers.

## Implementation Principles

- Preserve all guarantees in `README.md` — especially **Complete**, **Net**, **Conservative** (`intersects` never under-reports), **Bounded**, **Durable**, and deterministic simulation replay. Update `README.md`, `crates/node/README.md`, and `crates/node/index.d.ts` in the same commit as any public API or guarantee change.
- Keep `crates/live` free of threads, clocks, and unordered iteration (`crates/live/clippy.toml`).
- Never trust JavaScript property lookups for raw memory bounds in `crates/node`.
- Every correctness fix ships with a targeted regression test, simulator coverage where applicable, and a planted bug in `scripts/mutants` that a test catches.
- Every performance phase is backed by before/after numbers from `sqlive-bench` and `crates/node/bench/bench.mjs` (plus new benchmarks for sparse updates and two-sided range subscriptions).
- Execute in phase order: Phase 1 through Phase 5 (Phase 1–2 correctness/safety before Phase 3–4 refactors and Phase 5 API cleanup).

## Testing Strategy

- **Unit & integration tests (`cargo test --workspace`):** targeted tests for every fixed edge case (SQL constraints, `ORDER BY` soft-keyword aliases, FTS5 keyword content tables, `TEMP _sqlive_meta` guard, empty named parameters, `ReadSetIndex` range pruning, `QueryParams` borrows, `try_write`).
- **Deterministic simulator (`sqlive-sim`):** extend `crates/sim/src/live/{queries,schema,writes}.rs` using dedicated `Prng::stream`s so existing seeds stay valid; run a 10,000-seed sweep at each phase gate.
- **Node.js tests (`cd crates/node && npm test`):** add regression tests for TypedArray `byteLength` shadowing, `close()` with queued writes, external catch-up waking subscriptions, `-0`/`+0` index keys, `{}` named params, nested `write` inside `writeSync`, and mutated byte-array subscription params.
- **Mutation gate (`scripts/mutants`):** add a planted bug for every correctness/safety fix and confirm 100% catch rate.
- **Benchmarks (`cargo run --release -p sqlive-bench`, `cd crates/node && npm run bench`):** record before/after throughput, latency, and heap figures for Phases 3 and 4.

---

## Phase 1: Core `sqlive` Correctness & Guarantee Hardening

Goal:
Eliminate all verified under-reporting, metadata-shadowing, and cross-platform affinity bugs in `crates/live` while preserving deterministic simulation.

Scope:
- 1A **Fix `IN (...)` collation handling (`crates/live/src/constraints.rs:950-977`):** `matches!(item, Expr::Collate(..))` misses parenthesized RHS items such as `WHERE c IN ('a', ('b' COLLATE BINARY))` on a `NOCASE` column; `comparison()` then picks up the RHS collation and `target = Some(pending)` overwrites the entire `OneOf` constraint's collation with `BINARY`, even though SQLite uses the LHS collation for `IN` lists (under-reporting). Resolve the LHS column and its collation once, and ignore or reject RHS explicit collations regardless of parentheses.
- 1B **Fix `ORDER BY` result-alias check for `Expr::Name` (`crates/live/src/constraints.rs:1308-1312`):** `operand()` (`L840-843`) and `is_plain_column()` (`L1120`) both accept `Expr::Id | Expr::Name`, but `window_plan()` checks only `Expr::Id(id)` before calling `result_alias_named`, allowing soft-keyword result aliases (e.g. `key`, `left`, `row`) to bypass the alias check and produce a wrong window bound. Match `Expr::Id(id) | Expr::Name(id)`.
- 1C **Fix FTS5/FTS4 external `content = <keyword>` resolution & case-insensitive lookup (`crates/live/src/deps.rs:106-107, 264-285`):** `content_table()` only matches `TokenType::TK_ID | TokenType::TK_STRING`, silently dropping unquoted SQL-keyword table names (`content = key`, `content = row`, `content = query`) and leaving `every_commit = false` because the FTS shadow tables make `tables.is_empty()` false (under-reporting). Accept any non-delimiter identifier/keyword/string token after `content =`, fall back to `every_commit = true` if a `content =` option cannot be resolved cleanly, and add `COLLATE NOCASE` to the `sqlite_schema` query at `L107`.
- 1D **Qualify `main._sqlive_meta` and harden the write guard (`crates/live/src/db.rs:85, 252-259, 465-536`, `crates/live/src/read.rs:130`):** Qualify every internal query of `_sqlive_meta` as `main._sqlive_meta` so a caller's `CREATE TEMP TABLE/VIEW _sqlive_meta` cannot shadow and hijack versioning. Deny `CreateTempTable` / `CreateTempView` naming `_sqlive_meta` and `PRAGMA writable_schema` in `install_guard`. Guard `LiveDb::commit` with a drop/unwind guard so a panic during a write whose `Transaction::drop` rollback fails cannot leave `writer.conn` wedged in an open transaction.
- 1E **Eliminate cross-platform float drift in `numeric_affinity` (`crates/live/src/constraints.rs:664-730`):** On platforms where SQLite's `LONGDOUBLE_TYPE` is 64-bit `double` (including `win32-x64-msvc`), SQLite's `sqlite3AtoF` can differ by 1 ULP from Rust's `str::parse::<f64>()` for decimal strings with exponents or near-15-digit mantissas. Keep the exact <=18-digit integer fast path in Rust, and once syntax validation confirms a pure floating-point numeric string, delegate conversion to SQLite (`SELECT CAST(?1 AS REAL)` on `conn`, or return `None` if non-finite) so constant conversion matches SQLite bit-for-bit on every platform.
- 1F **Simulator and mutant coverage (`crates/sim/src/live/{queries,schema}.rs`, `crates/live/tests/`, `scripts/mutants`):** Add query shapes for parenthesized `COLLATE` in `IN`, soft-keyword `ORDER BY` aliases, keyword-named FTS5 content tables, and `TEMP` table guard tests, plus one planted bug per fix in `scripts/mutants`.

Out of scope:
- Node.js binding bugs (Phase 2).
- Memory/throughput optimization of `ReadSet`/`ReadSetIndex` (Phase 3).

Completion gate:
All Phase 1 regression tests pass, `scripts/check 10000` passes with 0 failures, and `scripts/mutants` catches every existing and newly added Phase 1 mutant.

Testing plan:
- Unit/integration tests in `crates/live/tests/{constraints,windows,queries,changefeed}.rs` for 1A–1E (verifying SQLite vs `read_set.intersects` directly).
- Extended simulator runs via `cargo run --release -p sqlive-sim -- 0 --seeds 10000`.
- Mutation check via `scripts/mutants --layers unit,sim,seeds`.

Status ledger:

| Status | Type | Item | Evidence / Gap |
| --- | --- | --- | --- |
| Complete | Work | 1A: Fix `IN (...)` RHS collation handling (`constraints.rs:950-977`) | `crates/live/src/constraints.rs` (`Expr::InList`); `in_list_with_parenthesized_rhs_collation_never_under_reports` in `crates/live/tests/windows.rs`. |
| Complete | Work | 1B: Match `Expr::Name` in `window_plan` alias check (`constraints.rs:1308`) | `crates/live/src/constraints.rs` (`window_plan`, `unquote_alias`); `single_quoted_and_keyword_order_by_aliases_bound_no_window` in `crates/live/tests/windows.rs`. |
| Complete | Work | 1C: Fix FTS5 `content = <keyword>` parsing & `COLLATE NOCASE` lookup (`deps.rs:107, 264-285`) | `crates/live/src/deps.rs` (`resolve`, `content_table`); `an_external_content_query_with_a_keyword_table_name_depends_on_it` and `a_contentless_full_text_table_keeps_shadow_table_read_sets` in `crates/live/tests/queries.rs`. |
| Complete | Work | 1D: Qualify `main._sqlive_meta`, harden `install_guard`, and add unwind rollback guard (`db.rs`, `read.rs:130`) | `crates/live/src/db.rs`, `crates/live/src/read.rs`; `a_closure_cannot_shadow_meta_with_temp_or_enable_writable_schema` and `a_panic_inside_write_rolls_back_and_leaves_the_writer_usable` in `crates/live/tests/changefeed.rs`. |
| Complete | Work | 1E: Delegate float conversion in `numeric_affinity` to SQLite (`constraints.rs:664-730`) | `crates/live/src/constraints.rs` (`numeric_affinity`, `number`); `numeric_affinity_delegates_decimals_and_exponents_to_sqlite` in `crates/live/tests/windows.rs`. |
| Complete | Test | 1F: Simulator shapes and `scripts/mutants` entries for 1A–1E | `Shape::InAndAlias` in `crates/sim/src/live/queries.rs`; `scripts/mutants` 6 of 6 caught (updated `parentheses hide an ORDER BY alias` + 5 new Phase 1 mutants). |
| Complete | Gate | Phase 1 gate (`scripts/check 10000` + `scripts/mutants`) | `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test --workspace --release`, `cargo run --release -p sqlive-sim -- 0 --seeds 10000` (0 of 10000 failed), `scripts/mutants --layers unit,sim,seeds` (6 of 6 caught). |

---

## Phase 2: Node.js Binding Safety, Lifecycle & Semantic Correctness

Goal:
Eliminate `unsafe` UB and memory-ordering bugs in `crates/node`, fix premature stream termination on `close()`, and align JS value/key semantics with Node.js and `crates/node/README.md`.

Scope:
- 2A **Eliminate TypedArray `byteLength` heap over-read UB (`crates/node/src/values.rs:165-191`):** Replace `napi_get_named_property(env, value, "byteLength")` with true byte-length computation from `napi_get_typedarray_info` (`kind`, `len`, `offset`) verified against `napi_get_arraybuffer_info(buffer)` (clamping/deriving exact element width, handling `Float16Array` without ever trusting user-overridable JS properties for `std::slice::from_raw_parts`).
- 2B **Fix `Slot` atomic acquire/release order (`crates/node/src/db.rs:78-90, 408-420`):** In `NativeDb::tx`, load `self.slot.job` (`Acquire`) *before* loading `self.slot.tx` (`Acquire`), properly pairing with `Slot::open`'s `tx` then `job` (`Release`) stores.
- 2C **Fix `LiveDb.close()` premature stream shutdown, missing `hub.read` in `Live.#query`, and unbounded `scratch` growth (`crates/node/index.js:44-52, 693-695, 933-937`, `crates/node/src/db.rs:540-547`):**
  - Keep `Hub` open after `db.close()` until all queued writer jobs settle (closing `Hub` immediately only when `outstanding === 0`, otherwise on the last job's `settle`), so streams/subscriptions receive events from queued writes before ending.
  - Call `this.#hub.read(result.version)` from `Live.#query` so external/uncertain catch-ups wake waiting streams.
  - Cap global `scratch` buffer replacement in `viewsOf()` at `1 << 20` bytes (matching `KEEP` in `crates/node/src/rows.rs:55`) so one large scan does not leak a multi-megabyte buffer for the lifetime of the process.
- 2D **Fix JS semantic edge cases (`crates/node/src/read_set.rs:138-184`, `crates/node/src/values.rs:287-345`, `crates/node/index.js:697-708, 842-860`):**
  - Normalize `-0.0 -> 0.0` and canonicalize `NaN` in `Key::Number` so `ReadSetIndex` obeys JavaScript SameValueZero key equality (`-0` matches `+0`).
  - Run `writeSync`'s callback inside `writing.run(...)` so calling `db.write()` or `db.vacuum()` inside `writeSync` rejects with `ERR_SQLIVE_WRITE_PENDING` as documented.
  - Reject non-plain parameter containers (`Uint8Array`, `ArrayBuffer`, `DataView`, `Date`, `Map`, `Set`, `RegExp`) with `TypeError` instead of treating them as named-parameter objects.
  - Snapshot byte-array elements inside `subscribe(sql, params)` (not only top-level array/object shallow copy) so caller mutation of a `Buffer`/`Uint8Array` cannot change future re-runs; omit the `readSet: undefined` property from `SubscriptionResult` objects to match `index.d.ts`.
- 2E **Node tests and mutants (`crates/node/test/`, `scripts/mutants`):** Add targeted tests for 2A–2D and corresponding mutants in `scripts/mutants`.

Out of scope:
- Empty named-parameter `{}` handling and removing duplicate `bind()` / `prefixed()` (handled cleanly together with `ParamValues` redesign in Phase 5A).

Completion gate:
`cd crates/node && npm run build && npm test`, `npx tsc --noEmit`, and `scripts/mutants --layers node` all pass with every new Phase 2 mutant caught.

Testing plan:
- Regression tests in `crates/node/test/{basics,changes,live}.test.mjs`:
  - Shadowed `byteLength` on `Uint8Array` binds only true underlying bytes without crash or over-read.
  - `db.close()` called while `db.write(...)` is queued delivers the committed event to an active `ChangeStream` and `Subscription` before closing.
  - External connection advancing the DB version wakes a waiting stream when `subscribe()` / `#rerun()` observes it.
  - `ReadSetIndex` treats `-0` and `+0` as the same key.
  - `db.write()` and `db.vacuum()` called inside `db.writeSync()` reject with `ERR_SQLIVE_WRITE_PENDING`.
  - Mutating a `Buffer` passed to `subscribe()` does not affect subsequent re-runs.
  - `Date` / `Uint8Array` passed directly as `params` throws `TypeError`.
  - Large query does not permanently enlarge global `scratch` past 1 MiB.

Status ledger:

| Status | Type | Item | Evidence / Gap |
| --- | --- | --- | --- |
| Complete | Work | 2A: Fix TypedArray `byteLength` heap over-read UB (`crates/node/src/values.rs:165-191`) | `typed_array_element_bytes` + `napi_get_arraybuffer_info` bounds check in `crates/node/src/values.rs`; `a typed array with a shadowed byteLength binds only its true bytes` in `crates/node/test/basics.test.mjs`. |
| Complete | Work | 2B: Fix `Slot` acquire/release load ordering (`crates/node/src/db.rs:408-420`) | `NativeDb::tx` loads `slot.job` (`Acquire`) before `slot.tx` (`Acquire`) in `crates/node/src/db.rs`. |
| Complete | Work | 2C: Defer `Hub.close()` until queued writes drain, add `hub.read` in `Live.#query`, cap `scratch` (`crates/node/index.js`) | `Hub.beginJob`/`endJob`, `Live.#query` `this.#hub.read(result.version)`, `MAX_SCRATCH = 1 << 20` in `crates/node/index.js`; tests `closing while writes are queued delivers their events before ending streams` and `a subscription query that sees a newer version wakes waiting streams` in `crates/node/test/changes.test.mjs`. |
| Complete | Work | 2D: Fix `-0`/`+0` index keys, `writeSync` ALS scope, non-plain `params`, deep-copied byte params, `SubscriptionResult` shape | `Key::number` in `crates/node/src/read_set.rs`, `checkParams`/`cloneParam`/`writing.run` in `crates/node/index.js`, non-plain checks in `crates/node/src/values.rs`; tests in `crates/node/test/{basics,changes}.test.mjs`. |
| Complete | Test | 2E: Node tests and `scripts/mutants` entries for 2A–2D | 7 new tests in `crates/node/test/{basics,changes}.test.mjs` (46 total pass); `scripts/mutants --layers node` 8 of 8 caught. |
| Complete | Gate | Phase 2 gate (`npm test`, `tsc --noEmit`, `scripts/mutants --layers node`) | `cargo clippy --workspace --all-targets -- -D warnings`, `npm test` (46/46 pass), `npx tsc --noEmit` clean, `scripts/mutants --layers node` (8/8 caught). |

---

## Phase 3: `ReadSet` & `ReadSetIndex` Memory, Lookup & Algorithmic Overhaul

Goal:
Cut `ReadSet` and `ReadSetIndex` heap usage by ~2.5–3x, eliminate per-comparison heap allocations, speed up `ReadSetIndex::affected` and re-inserts, and prevent `O(N)` degradation on two-sided range subscriptions.

Scope:
- 3A **Zero-allocation text comparisons (`crates/live/src/compare.rs:109-135`):** Compare `Value::Text` directly over byte slices/iterators for `Binary`, `NoCase`, and `Rtrim` without allocating `Vec<u8>` in `fold()`.
- 3B **Compact `ReadSet` & `Constraint` layout (`crates/live/src/compare.rs`, `constraints.rs`, `read_set.rs`, `read.rs`):**
  - Store shared column/table names as `Arc<str>` constructed once per query text in `Plan` (eliminating 2+ `String` heap allocations per `ReadSet`).
  - Shrink `Constraint` size (currently ~144 bytes): add a dedicated single-value equality `Condition::Eq(Value)` (avoiding `Vec<Value>` allocation for `col = ?`), box wider/rarer variants (`Range`, `Window`), and slim collation storage on `Constraint` to built-in collations (1 byte instead of 32 bytes for `Collation::Other(String)` — `Collation::Other` is already banned on constraints).
  - Pre-size `conjunction.constraints` from `Plan` (avoiding `shrink_to_fit()` reallocations) and fast-path single-table queries without allocating an intermediate `Analysis.tables` `BTreeMap`.
- 3C **Dense-slot `ReadSetIndex` without stored `places` (`crates/live/src/index.rs`):**
  - Remove `Entry.places: Vec<(String, Place)>` (~200–500 bytes and 2–3 heap allocs per entry) and recompute places deterministically from `entry.read_set` in `remove()`.
  - Store entries in a dense `Vec<Option<Slot<K>>>` with a free list and `BTreeMap<K, u32>` key map so every internal index set (`every_commit`, `whole`, `equal`, `from`, `upto`, `null`) stores a 4-byte `u32` slot ID instead of cloning `K`, and candidate validation uses `O(1)` slice indexing (`slots[id]`) instead of two `O(log N)` `BTreeMap` lookups (`predates` + `entries[key]`).
  - Use a compact `Bucket` (`One(u32) | Many(BTreeSet<u32>)`) so unique-key subscriptions (`WHERE user_id = ?`) allocate zero `BTreeSet` nodes.
  - Fast-path `insert(key, read_set)` when `key` already exists with unchanged `every_commit` and unchanged anchor place(s) (e.g. a `LIMIT` window shift on re-run): replace `read_set` in place with zero index mutations.
  - Guard `ColumnIndex::candidates` against empty `equal`/`from`/`upto` maps before allocating `EqKey` or cloning `Ordered`.
- 3D **Upper-bound pruning for two-sided `Range` constraints (`crates/live/src/index.rs`):** Replace naive lower-bound-only indexing of two-sided `Condition::Range { low: Some(..), high: Some(..) }` (which degrades to `O(N)` when new values exceed many existing ranges, e.g. pagination/time windows) with an interval-pruned structure (e.g. an augmented interval tree / max-high partitioned buckets on `from`) that guarantees `O(log N + k)` lookup while keeping deterministic iteration order.
- 3E **Benchmarks, simulator & mutants (`crates/bench/src/{index,memory}.rs`, `crates/live/tests/index.rs`, `scripts/mutants`):** Add benchmarks for unique-key subscriptions, re-insert churn, and 100k two-sided range subscriptions; update `README.md` if `Condition`/`Constraint` public types change.

Out of scope:
- Reader statement caching and writer read-back batching (Phase 4).

Completion gate:
- `sqlive-bench memory` shows substantial heap reduction for both standalone read sets and `ReadSetIndex` (target: <=220 bytes/read set alone, <=450 bytes/entry in `ReadSetIndex`, down from 390 / 1,041 bytes).
- `sqlive-bench index` improves single-change and batch throughput and shows `O(log N + k)` scaling on the new 100k two-sided range benchmark.
- `scripts/check 10000` and `scripts/mutants` pass with 0 failures.

Testing plan:
- Property test `crates/live/tests/index.rs` expanded with two-sided ranges, overlapping intervals, high churn (`insert` replacing in place vs changing anchors), and unique-key buckets against brute-force `intersects`.
- `cargo run --release -p sqlive-bench index` and `cargo run --release -p sqlive-bench memory` before and after.
- `scripts/check 10000` and `scripts/mutants`.

Status ledger:

| Status | Type | Item | Evidence / Gap |
| --- | --- | --- | --- |
| Complete | Work | 3A: Zero-allocation `compare()` for `Binary`, `NoCase`, `Rtrim` (`compare.rs`) | Implemented zero-alloc `compare_text` + `trim_spaces` and narrowed `Collation` to `Copy` built-ins (`Binary \| NoCase \| Rtrim`) with `KeyCollation` in `schema.rs` for `WITHOUT ROWID` PK SQL; verified by `compare::tests::compare_orders_every_pair_as_sqlite_does` and mutants `"NOCASE compare skips folding"`, `"RTRIM trims nothing"`. |
| Complete | Work | 3B: Compact `ReadSet`/`Constraint` layout with `Arc<str>`, `Condition::Eq`, slim collation, single-table fast path | Implemented `Condition::Eq(Value)`, `Condition::OneOf(Box<[Value]>)`, `Condition::Range(Box<Range>)`, `Filter::One(Conjunction)` / `Filter::AnyOf(Box<[Conjunction]>)` + `Filter::conjunctions()`, `Tables::Empty \| One \| Many`, `AnalyzedTables` single-table fast path, `Arc<str>` column/table keys, and `README.md` update; standalone `ReadSet` dropped from 37.2 MB (390 B/item) to 16.8 MB (176 B/item) (-54.9%). |
| Complete | Work | 3C: Dense-slot `ReadSetIndex`, drop `Entry.places`, `Bucket::One/Many`, in-place re-insert fast path, empty-map guards | Rewrote `crates/live/src/index.rs` with dense `u32` slots + free list, derived places on remove, `same_places` in-place re-insert fast path, `Bucket::One/Many`, `Found::Small/Bits`, and empty-map guards; `ReadSetIndex` (100k subs) dropped from 99.3 MB (1,041 B/item) to 22.6 MB (237 B/item) (-77.2%), RSS 138 MB -> 35 MB (-74.6%), `affected` 130,952 -> 331,756 events/s (2.53x), 5k-change batch 40.4 ms -> 9.8 ms (4.1x), Node `ReadSetIndex.affected` 110,936 -> 232,448 events/s (2.10x). |
| Complete | Work | 3D: Interval pruning for two-sided `Range` constraints (`index.rs`) | Added augmented AVL `IntervalTree` keyed by `low` with subtree `max_high` pruning (retaining inverted intervals for lossy/missing columns); verified by `index::tests::interval_tree_matches_brute_force_and_stays_balanced` and `intervals_handle_overlapping_inverted_lossy_and_missing_columns`; 100k `BETWEEN` ranges run at 0.07 µs/event (14.7M/s) above all ranges and 1.50 µs/event (666k/s) hitting 1 range. |
| Complete | Test | 3E: Expanded `tests/index.rs`, new range/churn benchmarks, and `scripts/mutants` updates | Added `intervals_handle_overlapping_inverted_lossy_and_missing_columns`, `reinsert_churn_and_bucket_transitions_match_brute_force`, two-sided `BETWEEN` + 100k in-place re-insert (12.89 ms) benchmarks in `crates/bench/src/index.rs`, and updated/added 16 mutants in `scripts/mutants` (16/16 caught). |
| Complete | Gate | Phase 3 gate (memory/index targets, `scripts/check 10000`, `scripts/mutants`) | `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test --workspace --release`, `cd crates/node && npm test` (46/46), `cargo run --release -p sqlive-sim -- 0 --seeds 10000` (0/10,000 failed), `scripts/mutants --check` + 16/16 Phase 3 mutants caught. |

---

## Phase 4: Query & Write Hot-Path Optimization

Goal:
Reduce single-query overhead, eliminate the 256-query cache-flush cliff, cut per-write internal SQL statements in half, and batch sparse rowid read-backs so secondary-index bulk updates/deletes do not degrade to N point queries.

Scope:
- 4A **Reader hot-path optimization (`crates/live/src/read.rs`, `crates/live/src/hash.rs`):**
  - Merge `Reader.cache` and `Reader.statements` into a single `BTreeMap` entry (halving map lookups and duplicate SQL `String` keys) and replace the full-cache `clear()` at `CACHED_QUERIES = 256` with deterministic LRU/clock eviction (ordered by monotonic access counter).
  - Hold prepared `Statement<'static>` for `BEGIN`, `ROLLBACK`, and the version/schema-cookie query directly on `Reader` instead of calling `conn.prepare_cached(...)` 3 times per query.
  - Pre-encode `RowHasher` column header bytes once per schema in `Cached` (avoiding `column_count` + `column_name` FFI calls on every query).
  - In `Reader::keep`, skip `raw_bind_parameter(i, Value::Null)` for positional-only queries whose previous run bound only scalar values (`Null`, `Integer`, `Real`), still clearing whenever named parameters or `Text`/`Blob` values were bound.
- 4B **Writer SQL consolidation & sparse rowid batching (`crates/live/src/db.rs`, `crates/live/src/capture.rs`, `crates/live/src/event.rs`, `crates/node/src/events.rs`):**
  - Combine the 4 internal SQLite statements per `write()` into 2:
    1. `SELECT version, schema, (SELECT schema_version FROM pragma_schema_version) FROM main._sqlive_meta WHERE id = 0`
    2. `UPDATE main._sqlive_meta SET version = version + 1, schema = (SELECT schema_version FROM pragma_schema_version) WHERE id = 0 RETURNING version, schema` (preserving `RETURNING` so FTS5 flushes while recording is active).
  - Replace `Capture.counts` `BTreeMap` with a dense `Vec` indexed by `table.index`, and cache the last resolved `(table_name, Arc<Table>)` in `Capture` to skip repeated `BTreeMap` lookups during bulk statements.
  - Batch non-consecutive and reverse-ordered rowids in `net_changes`: sort touch indices by `(table.index, rowid)` to coalesce contiguous/dense ranges and read sparse rowids in chunked `WHERE rowid IN (?1, ..., ?K)` queries, emitting `CommitEvent::changes` in exact first-touch order.
  - Share `RowChange.table` as `Arc<str>` (or shared table name reference) so bulk events do not allocate one `String` per changed row; cache the last table `napi_value` in `crates/node/src/events.rs:Keys` alongside column keys.
- 4C **Benchmarks & verification (`crates/bench/src/{queries,writes}.rs`, `crates/node/bench/bench.mjs`):** Add a sparse secondary-index bulk update/delete benchmark (e.g. `UPDATE chats SET body = ... WHERE room = ?` touching non-consecutive rowids) and a >256-query working-set benchmark to verify eviction behavior.

Out of scope:
- Skipping preupdate read-back (read-back remains the mechanism that guarantees **Net** + **Complete** across `SAVEPOINT` rollbacks and caught statement errors).
- Public API breaking changes (Phase 5).

Completion gate:
`sqlive-bench queries` and `sqlive-bench writes` (on tmpfs and disk, including sparse secondary-index updates/deletes) show measurable latency/throughput gains with no regressions, `scripts/check 10000` passes, and `scripts/mutants` catches every mutant (updating any mutant whose target line moved).

Testing plan:
- Unit tests verifying:
  - >256 distinct queries evict least-recently-used entries instead of flushing hot queries.
  - `Reader::keep` clears `Text`/`Blob` bindings and unbound named parameters identically to before.
  - `net_changes` produces byte-for-byte identical first-touch-ordered `CommitEvent`s for ascending, descending, interleaved multi-table, and sparse rowids (including deleted and net-unchanged rows).
- Before/after runs of `cargo run --release -p sqlive-bench queries`, `writes`, and `SQLIVE_BENCH_DIR=/dev/shm cargo run --release -p sqlive-bench writes`.
- `scripts/check 10000` and `scripts/mutants`.

Status ledger:

| Status | Type | Item | Evidence / Gap |
| --- | --- | --- | --- |
| Complete | Work | 4A: Merge reader caches with LRU eviction, hold `BEGIN`/`ROLLBACK`/meta statements, pre-encode hash header, skip scalar clear (`read.rs`, `hash.rs`) | Merged `Reader.cache` + `Reader.statements` into `QueryCache` with deterministic monotonic-clock LRU eviction; replaced `prepare_cached` and `pragma_schema_version` vtab in `Reader::begin`/`release` with 4 held `Statement<'static>`s (`BEGIN`, `ROLLBACK`, `SELECT version`, `PRAGMA schema_version` `OP_ReadCookie`); pre-encoded `HashHeader` + `LazyLock` `BASE_HASHER`; added `dirty_params` skip for positional scalar runs. Verified by `read::tests::query_cache_evicts_least_recently_used_entry` & `positional_scalar_run_followed_by_named_run_resets_unbound_params_to_null`. Rust 1-thread `query`: 5.9 -> 5.1 µs (195.7k qps, +18.1% vs `main`), 8-thread `query`: 703k -> 971k qps (+39.2% vs `main`), >256 working set: 8.7 -> 6.3 µs (1.40x), Node 1-thread `query`: 7.5 -> 6.7 µs (+15.8% vs `main`). |
| Complete | Work | 4B: Writer SQL constants + `OP_ReadCookie`, dense `Capture` counts + `SeenRowids` range fast path + last-table cache, batched sparse `net_changes`, shared `RowChange.table` + Node table-key cache | Benchmarks showed `(SELECT schema_version FROM pragma_schema_version)` vtab calls `sqlite3_prepare_v2` per call, so kept direct `PRAGMA schema_version` (`OP_ReadCookie`) with `&'static str` constants (zero `format!`). Replaced `Capture.counts` `BTreeMap` with dense `Vec<usize>`, added `last_table` cache & `SeenRowids::Empty\|Range\|Set` zero-alloc fast path; added zero-buffer contiguous streaming fast path + sorted coalesced `BETWEEN` + chunked `IN (?1..=?64)` sparse read-back preserving first-touch order; changed `RowChange.table` / `Table.name` to `Arc<str>` + cached table `napi_value` in `crates/node/src/events.rs`. Bulk 1k inserts +9.5%, updates +12.5%, deletes +7.2%, sparse updates +5.1%, sparse deletes +3.0%; 200k-row peak heap dropped 215.8 -> 203.2 MB. |
| Complete | Test | 4C: Add sparse-update and >256-query benchmarks; update affected `scripts/mutants` anchors | Added sparse secondary-index update/delete workloads in `crates/bench/src/writes.rs`, 200-hot + 100-cold working-set workload in `crates/bench/src/queries.rs`, `net_changes_preserves_first_touch_order_for_reverse_sparse_and_interleaved_writes` in `crates/live/tests/changefeed.rs`, and updated/added 15 mutants in `scripts/mutants` (15/15 caught). |
| Complete | Gate | Phase 4 gate (benchmarks improved, `scripts/check 10000`, `scripts/mutants`) | `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test --workspace --release`, `cd crates/node && npm test` (46/46), `cargo run --release -p sqlive-sim -- 0 --seeds 10000` (0/10,000 failed), `scripts/mutants --check` + 15/15 Phase 4 mutants caught. |

---

## Phase 5: Public API Cleanup, Deduplication & Lock-Free Subscription Ergonomics

Goal:
Eliminate cross-crate duplication, fix Rust and Node.js API ergonomics rough edges, remove unnecessary `unsafe` lifetime erasure, and provide a clean lock-free-query pattern for concurrent subscriptions.

Scope:
- 5A **Unified `ParamValues` & borrowed `QueryParams` (`crates/live/src/params.rs`, `read.rs:506-525`, `constraints.rs:569-588`, `crates/node/src/{db,values}.rs`):**
  - Distinguish positional vs named parameter mode in `ParamValues` so empty named parameters (`{}` in Node, `named_params! {}` in Rust) bind all named parameters as `NULL` as documented, instead of failing with `InvalidParameterCount`.
  - Implement `QueryParams` for `&ParamValues`, `&[T]`, and `&[T; N]` so subscriptions re-run without cloning parameter vectors.
  - Expose shared parameter-binding and bare-key resolution (using `Statement::parameter_index` for `:name`/`@name`/`$name` and cached `Parameters` on `Reader`) so `crates/node` deletes its duplicate `bind()` (`crates/node/src/db.rs:327-347`) and its 60-line hand-rolled `prefixed()` SQL scanner (`crates/node/src/values.rs:350-411`).
- 5B **Rust API hygiene & `try_write` (`crates/live/src/{db,error,lib,read}.rs`, `crates/node/src/{db,query}.rs`):**
  - Make `LiveDb::changes(&self) -> Changes` infallible (removing the always-`Ok` `Result`).
  - Add `LiveDb::try_write<T, E>(&self, f: impl FnOnce(&Transaction<'_>) -> std::result::Result<T, E>)` (returning typed user rollback errors cleanly without committing a no-op version bump or smuggling errors through `rusqlite::Error::ToSqlConversionFailure`, and adopt it in `crates/node/src/db.rs`).
  - Remove accidental unused `pub use compare::Affinity` from `crates/live/src/lib.rs:24`; mark `Options` and `Error` `#[non_exhaustive]`.
  - Hold `Arc<Readers>` inside `Snapshot` (or provide `LiveDb::snapshot_owned(self: &Arc<Self>)`) to delete the `unsafe` `transmute::<Snapshot<'_>, Snapshot<'static>>` in `crates/node/src/query.rs:207`.
- 5C **Lock-free subscription registration helper & `examples/chat` refactor (`crates/live/src/{db,log}.rs`, `examples/chat/src/lib.rs:287-338`, `README.md`):**
  - Add a deterministic, thread-free catch-up check (e.g. `LiveDb::intersects_since(&self, read_set: &ReadSet, through: Version) -> Result<bool>` or `Log` range check) so apps can run `db.query()` *outside* their subscription-hub lock, then acquire the lock and either insert directly (when `result.version >= follower_version`) or check `(result.version, follower_version]` for intervening intersecting events.
  - Refactor `examples/chat` `Chat::join` to execute `db.query()` outside `lock(&self.hub)` using this mechanism, eliminating global serialization of concurrent joins behind SQLite query execution.
- 5D **Contract & documentation sync (`README.md`, `crates/node/README.md`, `crates/node/index.d.ts`):** Document `PRAGMA foreign_keys = ON` in `README.md` and `crates/node/README.md`, update Rust examples for infallible `db.changes()`, `try_write`, borrowed `QueryParams`, and lock-free subscription joins, and verify all TypeScript declarations match runtime shapes.

Out of scope:
- Spawning background threads or async runtimes inside `crates/live`.

Completion gate:
All workspace crates, `examples/chat`, and `crates/node` compile cleanly with `-D warnings`, `README.md` / `crates/node/README.md` / `crates/node/index.d.ts` reflect every API change, `scripts/check 10000` passes, and `scripts/mutants` catches every mutant.

Testing plan:
- Rust tests for empty named params (`named_params! {}`), borrowed `QueryParams` (`&ParamValues`, `&[i64]`, `&[i64; 2]`), `try_write` domain rollback leaving version unchanged and publishing no event, `intersects_since` (hit, miss, and `Error::Lagged`), and owned snapshot lifecycle.
- Node tests for `{}` empty named-params object, bare-key resolution with `:`, `@`, `$` (including `$a(b)` / multiple prefixes), and `NativeSnapshot` drop safety.
- `examples/chat` integration tests (`cargo test -p chat-example`) including concurrent `watch()`/`post()` stress test proving no missed updates without holding `Hub` lock during `db.query()`.
- Full release gate: `scripts/check 10000`, `scripts/mutants`, and `cd crates/node && npx tsc --noEmit`.

Status ledger:

| Status | Type | Item | Evidence / Gap |
| --- | --- | --- | --- |
| Complete | Work | 5A: Explicit positional/named `ParamValues`, borrowed `QueryParams`, shared binding & delete Node `bind()`/`prefixed()` | Refactored `ParamValues` to `enum ParamValues { Positional(Vec<Value>), Named(Vec<(String, Value)>) }` with `ParamValues::bind`, SQLite-backed bare-key resolution (`resolve_parameter_index` + `Parameters::resolve`), and borrowed `QueryParams` (`&ParamValues`, `&Vec<T>`, `&[T]`, `&[T; N]` for SQLite types). Deleted duplicate `bind()` in `crates/node/src/db.rs` and the 100-line `prefixed()` lexer in `crates/node/src/values.rs`. Verified by `params::tests::bare_keys_resolve_against_sqlite_parameters`, `empty_named_params_and_borrowed_query_params`, and Node `empty named params {} bind omitted parameters as null and bare keys resolve prefixes`. |
| Complete | Work | 5B: Infallible `changes()`, `try_write`, remove `pub use Affinity`, `#[non_exhaustive]` `Options`/`Error`, remove `Snapshot` `transmute` | Made `LiveDb::changes(&self) -> Changes` infallible; added `LiveDb::try_write<T, E>` and adopted it in `crates/node/src/db.rs` (deleting `callback_failed()`); removed `pub use compare::Affinity`; marked `Options` (with fluent `with_*` builders) and `Error` `#[non_exhaustive]`; moved `Readers` behind `Arc<Readers>` with a `closed` flag so `Snapshot` is lifetime-free and deleted `unsafe transmute::<Snapshot<'_>, Snapshot<'static>>` in `crates/node/src/query.rs`. Verified by `try_write_domain_rollback_leaves_version_unchanged_and_publishes_nothing` and snapshot drop tests. |
| Complete | Work | 5C: Add thread-free catch-up check (`intersects_since`) and move `Chat::join` query outside `Hub` lock | Added `Log::intersects_since` / `LiveDb::intersects_since(&self, read_set: &ReadSet, through: Version) -> Result<bool>` and refactored `examples/chat/src/lib.rs` `Chat::join` to execute `db.query()` outside `lock(&self.hub)`, reconciling `(result.version, hub.followed]` via `intersects_since` and preventing version regressions. Verified by `intersects_since_reports_hit_miss_lagged_and_future` and multi-thread `concurrent_joins_and_posts_never_miss_updates`. |
| Complete | Doc | 5D: Update `README.md`, `crates/node/README.md`, `crates/node/index.d.ts` (including `foreign_keys = ON` and Phase 5 APIs) | Documented `PRAGMA foreign_keys = ON`, guarded pragmas/temp shadowing, `Options` builders, `try_write`, borrowed `QueryParams`, empty `named_params! {}`, and lock-free `intersects_since` joins; `cd crates/node && npx tsc --noEmit` exits 0. |
| Complete | Test | Phase 5 unit, Node, chat concurrency tests, and `scripts/mutants` entries | Added Rust, Node (47/47), and `chat-example` (15/15) tests plus updated/added 7 Phase 5 mutants in `scripts/mutants` (7/7 caught). |
| Complete | Gate | Phase 5 gate (`scripts/check 10000`, `scripts/mutants`, `tsc --noEmit`) | `cargo fmt --all --check`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test --workspace --release`, `cd crates/node && npm test && npx tsc --noEmit`, `cargo run --release -p sqlive-sim -- 0 --seeds 10000` (0/10,000 failed), `scripts/mutants --check` + 7/7 Phase 5 mutants caught; end-to-end benchmarks confirm zero regressions (8-thread `query` at 1,006,153 qps). |
