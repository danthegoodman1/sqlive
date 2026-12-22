//! Queries against SQLite on disk: rows, versions, snapshots, and the read
//! sets that decide when a result is stale.

mod common;

use common::open;
use sqlive::rusqlite::{named_params, params};
use sqlive::{CommitEvent, Error, LiveDb, Options, Value};

fn ints(row: &sqlive::rusqlite::Row<'_>) -> sqlive::rusqlite::Result<i64> {
    row.get(0)
}

/// Every column of a row.
fn values(row: &sqlive::rusqlite::Row<'_>) -> sqlive::rusqlite::Result<Vec<Value>> {
    (0..row.as_ref().column_count())
        .map(|i| row.get(i))
        .collect()
}

/// The event a write publishes.
fn commit(db: &LiveDb, sql: &str) -> CommitEvent {
    let ((), version) = db.write(|tx| tx.execute_batch(sql)).expect("write");
    let event = db
        .changes_since(version - 1)
        .expect("stream")
        .try_next()
        .expect("an event")
        .expect("no lag");
    event.as_ref().clone()
}

#[test]
fn a_query_returns_rows_its_version_and_what_it_read() {
    let db = open(
        "query",
        "CREATE TABLE todos (id INTEGER PRIMARY KEY, list_id INTEGER, title TEXT, done INTEGER);
         INSERT INTO todos (list_id, title, done) VALUES (5, 'a', 0), (5, 'b', 1), (6, 'c', 0);",
    );
    let result = db
        .query(
            "SELECT title FROM todos WHERE list_id = ?1 ORDER BY id DESC",
            [5],
            |r| r.get::<_, String>(0),
        )
        .unwrap();
    assert_eq!(result.rows, ["b", "a"]);
    assert_eq!(result.version, db.version());
    assert_eq!(result.read_set.version(), result.version);
    assert_eq!(
        result.read_set.to_string(),
        "todos[id, list_id, title] where list_id = 5"
    );
}

#[test]
fn parameters_bind_by_position_and_by_name() {
    let db = open(
        "params",
        "CREATE TABLE t (a, b); INSERT INTO t VALUES (1, 'x'), (2, 'y'), (3, 'x');",
    );
    let by_tuple = db
        .query("SELECT a FROM t WHERE a > ?1 AND b = ?2", (1, "x"), ints)
        .unwrap();
    assert_eq!(by_tuple.rows, [3]);
    let by_vec = db
        .query("SELECT a FROM t WHERE a IN (?1, ?2)", vec![1, 2], ints)
        .unwrap();
    assert_eq!(by_vec.rows, [1, 2]);
    let by_name = db
        .query(
            "SELECT a FROM t WHERE b = :b",
            named_params! { ":b": "y" },
            ints,
        )
        .unwrap();
    assert_eq!(by_name.rows, [2]);
    let by_macro = db
        .query("SELECT a FROM t WHERE a = ?1", params![3], ints)
        .unwrap();
    assert_eq!(by_macro.rows, [3]);
    let none = db.query("SELECT count(*) FROM t", (), ints).unwrap();
    assert_eq!(none.rows, [3]);
    assert!(
        db.query("SELECT ?1", [1, 2], ints).is_err(),
        "too many parameters"
    );
    assert!(
        db.query("SELECT a FROM t WHERE a = ?1 OR b = ?2", [1], ints)
            .is_err(),
        "too few parameters"
    );
}

#[test]
fn a_read_set_finds_its_tables_in_any_case() {
    let db = open(
        "case",
        "CREATE TABLE Todos (id INTEGER PRIMARY KEY, Title TEXT);",
    );
    let result = db
        .query("SELECT title FROM TODOS", (), |r| r.get::<_, String>(0))
        .unwrap();
    let event = commit(&db, "INSERT INTO todos (title) VALUES ('a')");
    assert_eq!(&*event.changes[0].table, "Todos");
    assert!(result.read_set.intersects(&event), "{}", result.read_set);
}

#[test]
fn a_named_parameter_left_unbound_is_null_on_every_run() {
    let db = open(
        "unbound",
        "CREATE TABLE t (a); INSERT INTO t VALUES (1), (2);",
    );
    let sql = "SELECT a FROM t WHERE a = :a OR :all IS NOT NULL ORDER BY a";
    let all = db
        .query(sql, named_params! { ":a": 1, ":all": 1 }, ints)
        .unwrap();
    assert_eq!(all.rows, [1, 2]);
    let one = db.query(sql, named_params! { ":a": 1 }, ints).unwrap();
    assert_eq!(one.rows, [1], "an unbound parameter is NULL");
}

#[test]
fn a_query_runs_inside_another_querys_row_mapping() {
    let db = open(
        "nested",
        "CREATE TABLE t (a); INSERT INTO t VALUES (1), (2);",
    );
    let snapshot = db.snapshot().unwrap();
    let sql = "SELECT a FROM t WHERE a >= ?1 ORDER BY a";
    let outer = snapshot
        .query(sql, [1], |row| {
            let a: i64 = row.get(0)?;
            let inner = snapshot.query(sql, [a], ints).expect("inner query");
            Ok((a, inner.rows))
        })
        .unwrap();
    assert_eq!(outer.rows, [(1, vec![1, 2]), (2, vec![2])]);
    assert_eq!(snapshot.query(sql, [2], ints).unwrap().rows, [2]);
}

#[test]
fn views_ctes_subqueries_and_joins_report_their_base_tables() {
    let db = open(
        "deps",
        "CREATE TABLE a (id INTEGER PRIMARY KEY, x, y, z);
         CREATE TABLE b (id INTEGER PRIMARY KEY, a_id, w);
         CREATE TABLE c (id INTEGER PRIMARY KEY, v);
         CREATE VIEW av AS SELECT x FROM a WHERE y > 0;",
    );
    let read = |sql: &str| db.query(sql, (), |_| Ok(())).unwrap().read_set.to_string();
    assert_eq!(read("SELECT * FROM av"), "a[x, y]");
    assert_eq!(read("WITH q AS (SELECT z FROM a) SELECT * FROM q"), "a[z]");
    assert_eq!(
        read("SELECT x FROM a WHERE id IN (SELECT a_id FROM b WHERE w = 1)"),
        "a[id, x]; b[a_id, w]"
    );
    assert_eq!(
        read("SELECT a.x, c.v FROM a JOIN c ON c.id = a.z"),
        "a[x, z]; c[id, v]"
    );
    assert_eq!(read("SELECT count(*) FROM c"), "c[]");
}

#[test]
fn intersects_finds_the_events_that_can_change_a_result() {
    let db = open(
        "intersects",
        "CREATE TABLE t (id INTEGER PRIMARY KEY, a, b, c);
         CREATE TABLE other (x);
         INSERT INTO t VALUES (1, 1, 1, 1);",
    );
    let read_set = db
        .query("SELECT a FROM t WHERE b = 1", (), |_| Ok(()))
        .unwrap()
        .read_set;
    assert_eq!(read_set.to_string(), "t[a, b] where b = 1");
    let count = db
        .query("SELECT count(*) FROM t", (), |_| Ok(()))
        .unwrap()
        .read_set;

    let unread = commit(&db, "UPDATE t SET c = 2");
    assert!(
        !read_set.intersects(&unread),
        "an update to an unread column"
    );
    assert!(!count.intersects(&unread), "count(*) reads no column");
    let selected = commit(&db, "UPDATE t SET a = 5");
    assert!(read_set.intersects(&selected), "a matching row changed");
    commit(&db, "UPDATE t SET a = 0.0");
    let negative_zero = commit(&db, "UPDATE t SET a = -0.0");
    assert_eq!(negative_zero.changes.len(), 1);
    assert!(
        read_set.intersects(&negative_zero),
        "0.0 to -0.0 is a change"
    );
    let leaving = commit(&db, "UPDATE t SET b = 2");
    assert!(read_set.intersects(&leaving), "a row left the filter");
    let outside = commit(&db, "UPDATE t SET a = 6");
    assert!(!read_set.intersects(&outside), "a row outside the filter");
    let elsewhere = commit(&db, "INSERT INTO other VALUES (1)");
    assert!(!read_set.intersects(&elsewhere), "another table");
    let missing = commit(&db, "INSERT INTO t VALUES (2, 0, 0, 0)");
    assert!(
        !read_set.intersects(&missing),
        "an insert the filter rejects"
    );
    assert!(count.intersects(&missing));
    let entering = commit(&db, "INSERT INTO t VALUES (3, 0, 1, 0)");
    assert!(
        read_set.intersects(&entering),
        "an insert the filter accepts"
    );
    let deleted = commit(&db, "DELETE FROM t WHERE id = 3");
    assert!(read_set.intersects(&deleted), "a matching row deleted");
    assert!(count.intersects(&deleted));
    let schema = commit(&db, "CREATE TABLE more (y)");
    assert!(read_set.intersects(&schema), "a schema change");

    let current = db
        .query("SELECT a FROM t WHERE b = 1", (), |_| Ok(()))
        .unwrap()
        .read_set;
    assert!(
        !current.intersects(&deleted),
        "an event at or below the read set's version"
    );
    let next = commit(&db, "INSERT INTO t VALUES (4, 0, 1, 0)");
    assert_eq!(next.version, current.version() + 1);
    assert!(
        current.intersects(&next),
        "the event right after the version"
    );
}

/// Events leave `VIRTUAL` columns out, and `oid` names one here instead of the
/// rowid.
#[test]
fn a_virtual_column_named_like_the_rowid_sees_its_updates() {
    for name in ["oid", "RowId", "_rowid_"] {
        for (key, options) in [
            ("INTEGER PRIMARY KEY", ""),
            ("PRIMARY KEY", "WITHOUT ROWID"),
        ] {
            let db = open(
                "virtual-rowid",
                &format!(
                    "CREATE TABLE t (id {key}, v, {name} AS (v * 2) VIRTUAL) {options};
                     INSERT INTO t VALUES (1, 1), (2, 2);"
                ),
            );
            for sql in [
                format!("SELECT {name} FROM t WHERE id = 1"),
                format!("SELECT count(*) FROM t WHERE {name} = 2"),
            ] {
                let held = db.query(&sql, (), ints).unwrap();
                let event = commit(&db, "UPDATE t SET v = v + 10 WHERE id = 1");
                let fresh = db.query(&sql, (), ints).unwrap();
                assert_ne!(held.rows, fresh.rows, "{sql}");
                assert!(held.read_set.intersects(&event), "{sql}");
                commit(&db, "UPDATE t SET v = 1 WHERE id = 1");
            }
        }
    }
}

/// SQLite reports a table read without columns by an empty column name.
#[test]
fn a_column_with_an_empty_name_sees_its_updates() {
    let db = open(
        "empty-name",
        "CREATE TABLE t (id INTEGER PRIMARY KEY, a, \"\" INT);
         INSERT INTO t VALUES (1, 5, 1), (2, 6, 2);",
    );
    for sql in [
        "SELECT \"\" FROM t ORDER BY id",
        "SELECT max(\"\") FROM t",
        "SELECT count(*) FROM t WHERE \"\" = 1",
        "SELECT t.[] FROM t WHERE a = 5 AND t.[] = 1",
    ] {
        let held = db.query(sql, (), ints).unwrap();
        let event = commit(&db, "UPDATE t SET \"\" = 9 WHERE id = 1");
        let fresh = db.query(sql, (), ints).unwrap();
        assert_ne!(held.rows, fresh.rows, "{sql}");
        assert!(held.read_set.intersects(&event), "{sql}");
        commit(&db, "UPDATE t SET \"\" = 1 WHERE id = 1");
    }
}

/// SQLite hands the authorizer the schema's name as the query spells it, when
/// the query reads a table and none of its columns.
#[test]
fn a_schema_name_in_any_case_keeps_its_table() {
    for sql in [
        "SELECT count(*) FROM main.t",
        "SELECT count(*) FROM MAIN.t",
        "SELECT sum(1) FROM u, \"Main\".t",
        "SELECT EXISTS (SELECT 1 FROM [mAIN].t WHERE 1)",
        "SELECT count(*) FROM (SELECT 1 FROM Main.t LIMIT 5)",
    ] {
        let db = open(
            "schema-name",
            "CREATE TABLE t (a); CREATE TABLE u (b); INSERT INTO u VALUES (1);",
        );
        let held = db.query(sql, (), values).unwrap();
        let event = commit(&db, "INSERT INTO t VALUES (1)");
        assert_ne!(db.query(sql, (), values).unwrap().rows, held.rows, "{sql}");
        assert!(held.read_set.reads_rows_of("t"), "{sql}");
        assert!(held.read_set.intersects(&event), "{sql}");
    }
}

/// `NOCASE` compares text up to its first NUL, then by length.
#[test]
fn nocase_text_with_a_nul_matches_as_sqlite_compares_it() {
    let db = open(
        "nocase-nul",
        "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT COLLATE NOCASE);
         CREATE TABLE k (name TEXT COLLATE NOCASE PRIMARY KEY, v) WITHOUT ROWID;",
    );
    let sql = "SELECT id FROM t WHERE name = ?1";
    let held = db.query(sql, ["x\0b"], ints).unwrap();
    assert!(held.rows.is_empty());
    let event = commit(&db, "INSERT INTO t VALUES (1, 'X' || char(0) || 'c')");
    assert_eq!(db.query(sql, ["x\0b"], ints).unwrap().rows, [1]);
    assert!(held.read_set.intersects(&event));
    let other = commit(&db, "INSERT INTO t VALUES (2, 'X' || char(0) || 'cd')");
    assert!(!held.read_set.intersects(&other));

    // Both texts name one row, so the key identifies it through the change.
    commit(&db, "INSERT INTO k VALUES ('a' || char(0) || 'b', 1)");
    let event = commit(&db, "UPDATE k SET name = 'A' || char(0) || 'c', v = 2");
    assert_eq!(event.changes.len(), 1);
    assert_eq!(event.changes[0].op, sqlive::Op::Update);
}

/// `rtreecheck` reads an R-Tree's tables without the authorizer.
#[test]
fn an_rtree_check_sees_every_commit() {
    let db = open(
        "rtreecheck",
        "CREATE VIRTUAL TABLE r USING rtree (id, x0, x1); INSERT INTO r VALUES (1, 4, 5);",
    );
    let sql = "SELECT rtreecheck('r')";
    let held = db.query(sql, (), values).unwrap();
    let event = commit(&db, "INSERT INTO r_rowid (rowid, nodeno) VALUES (99, 1)");
    assert_ne!(db.query(sql, (), values).unwrap().rows, held.rows);
    assert!(held.read_set.intersects(&event));
}

#[test]
fn an_update_between_texts_that_are_not_utf8_intersects() {
    let db = open(
        "lossy",
        "CREATE TABLE t (id INTEGER PRIMARY KEY, body);
         INSERT INTO t VALUES (1, CAST(x'ff' AS TEXT));",
    );
    let read_set = db
        .query("SELECT body FROM t", (), |_| Ok(()))
        .unwrap()
        .read_set;
    let event = commit(&db, "UPDATE t SET body = CAST(x'fe' AS TEXT)");
    assert_eq!(event.changes.len(), 1, "the bytes changed");
    assert!(
        read_set.intersects(&event),
        "both texts read as U+FFFD, but they differ"
    );
}

#[test]
fn a_query_of_the_version_table_sees_every_commit() {
    let db = open("meta", "CREATE TABLE t (a);");
    let read_set = db
        .query("SELECT version FROM _sqlive_meta", (), ints)
        .unwrap()
        .read_set;
    assert!(read_set.intersects(&commit(&db, "INSERT INTO t VALUES (1)")));
}

#[test]
fn a_query_of_an_internal_table_sees_every_commit() {
    let db = open(
        "sequence",
        "CREATE TABLE t (id INTEGER PRIMARY KEY AUTOINCREMENT, x);",
    );
    let read_set = db
        .query("SELECT seq FROM sqlite_sequence WHERE name = 't'", (), ints)
        .unwrap()
        .read_set;
    let event = commit(&db, "INSERT INTO t (x) VALUES (1)");
    assert!(
        event.changes.iter().all(|c| &*c.table == "t"),
        "the hook reports no sqlite_sequence change: {event:?}"
    );
    assert!(read_set.intersects(&event));
}

#[test]
fn a_held_snapshot_ignores_later_writes() {
    let db = open("snapshot", "CREATE TABLE t (a); INSERT INTO t VALUES (1);");
    let snapshot = db.snapshot().unwrap();
    let held = snapshot.version();
    db.write(|tx| tx.execute_batch("INSERT INTO t VALUES (2)"))
        .unwrap();
    let old = snapshot.query("SELECT count(*) FROM t", (), ints).unwrap();
    assert_eq!((old.rows[0], old.version), (1, held));
    let fresh = db.query("SELECT count(*) FROM t", (), ints).unwrap();
    assert_eq!((fresh.rows[0], fresh.version), (2, held + 1));
    let again = snapshot.query("SELECT a FROM t", (), ints).unwrap();
    assert_eq!(again.rows, [1]);
    drop(snapshot);
    let late = db.changes_since(held).unwrap().try_next().unwrap().unwrap();
    assert!(
        old.read_set.intersects(&late),
        "the commit after the snapshot reaches a stream from its version"
    );
}

#[test]
fn a_query_may_not_end_its_snapshot_reach_another_database_or_write() {
    let db = open("guard", "CREATE TABLE t (a);");
    let snapshot = db.snapshot().unwrap();
    for sql in [
        "COMMIT",
        "BEGIN",
        "SAVEPOINT s",
        "ATTACH ':memory:' AS other",
        "PRAGMA query_only = 0",
        "PRAGMA user_version",
        "INSERT INTO t VALUES (1)",
    ] {
        assert!(snapshot.query(sql, (), |_| Ok(())).is_err(), "{sql}");
    }
    let columns = snapshot
        .query("SELECT name FROM pragma_table_info('t')", (), |r| {
            r.get::<_, String>(0)
        })
        .unwrap();
    assert_eq!(columns.rows, ["a"], "pragma functions are reads");
}

#[test]
fn a_schema_change_refreshes_the_reads_of_a_repeated_query() {
    let db = open("cache", "CREATE TABLE t (a);");
    let sql = "SELECT * FROM t";
    let before = db.query(sql, (), |_| Ok(())).unwrap();
    assert_eq!(before.read_set.to_string(), "t[a]");
    db.write(|tx| tx.execute_batch("ALTER TABLE t ADD COLUMN b"))
        .unwrap();
    let after = db.query(sql, (), |_| Ok(())).unwrap();
    assert_eq!(after.read_set.to_string(), "t[a, b]");
}

#[test]
fn a_full_text_query_depends_on_its_shadow_tables() {
    let db = open("fts", "CREATE VIRTUAL TABLE docs USING fts5 (body);");
    let read_set = db
        .query("SELECT rowid FROM docs WHERE docs MATCH ?1", ["milk"], ints)
        .unwrap()
        .read_set;
    let event = commit(&db, "INSERT INTO docs VALUES ('buy milk')");
    assert!(!event.changes.is_empty());
    assert!(
        event.changes.iter().all(|c| c.table.starts_with("docs_")),
        "writes reach only the shadow tables: {event:?}"
    );
    assert!(
        event.changes.iter().any(|c| &*c.table == "docs_idx"),
        "the index entries FTS5 holds back for the commit are in the event: {event:?}"
    );
    assert!(read_set.intersects(&event), "{read_set}");
}

#[test]
fn a_result_never_runs_ahead_of_the_log() {
    // Each commit checkpoints a 64 KiB row after it becomes visible and
    // before `write` publishes its event, which gives the readers time to
    // see it first.
    let options = Options::default().with_checkpoint_pages(1);
    let db = LiveDb::open_with(common::temp_db("race"), options).unwrap();
    db.write(|tx| tx.execute_batch("CREATE TABLE t (a, b);"))
        .unwrap();
    let mut follower = db.changes();
    #[allow(clippy::disallowed_methods)]
    std::thread::scope(|scope| {
        scope.spawn(|| {
            for i in 0..300 {
                db.write(|tx| tx.execute("INSERT INTO t VALUES (?1, zeroblob(65536))", [i]))
                    .unwrap();
            }
        });
        for _ in 0..4 {
            scope.spawn(|| {
                for _ in 0..300 {
                    let result = db.query("SELECT count(*) FROM t", (), ints).unwrap();
                    db.changes_since(result.version)
                        .expect("a result's version has been published");
                }
            });
        }
    });
    let last = db.query("SELECT count(*) FROM t", (), ints).unwrap();
    assert_eq!(last.rows, [300]);
    assert_eq!(last.version, db.version());
    // Readers that saw a commit before its publish waited for it, so the
    // log never lost track and a stream from before the writes saw them all.
    for _ in 0..300 {
        follower
            .try_next()
            .expect("an event")
            .expect("a reader never forces a lag");
    }
}

#[test]
fn an_external_content_query_depends_on_its_content_table() {
    let db = open(
        "content",
        "CREATE TABLE items (id INTEGER PRIMARY KEY, body TEXT);
         CREATE VIRTUAL TABLE f USING fts5 (body, content = 'items', content_rowid = 'id');
         INSERT INTO items VALUES (1, 'hello');
         INSERT INTO f (rowid, body) VALUES (1, 'hello');",
    );
    let read_set = db
        .query("SELECT body FROM f WHERE f MATCH 'hello'", (), |r| {
            r.get::<_, String>(0)
        })
        .unwrap()
        .read_set;
    assert!(read_set.tables().any(|t| t.name() == "items"), "{read_set}");
    let event = commit(&db, "UPDATE items SET body = 'hello there'");
    assert!(read_set.intersects(&event), "{read_set}");
}

/// Tables `a` and `b` that share the column `k`, a view that joins them by
/// it, and a table no query here reads.
fn joined(name: &str) -> LiveDb {
    open(
        name,
        "CREATE TABLE a (k, x);
         CREATE TABLE b (k, y);
         CREATE TABLE other (z);
         CREATE VIEW v AS SELECT a.x AS x FROM a JOIN b USING (k);
         CREATE VIEW ones AS SELECT 1 AS one FROM a NATURAL JOIN b;
         CREATE VIEW outer_ones AS SELECT one FROM ones;
         INSERT INTO a VALUES (1, 'one'), (2, 'two');
         INSERT INTO b VALUES (1, 'uno');",
    )
}

#[test]
fn a_join_by_column_name_reads_every_column_of_the_tables_it_opens() {
    for sql in [
        "SELECT a.x FROM a JOIN b USING (k)",
        "SELECT a.x FROM a NATURAL JOIN b",
        "SELECT a.x FROM a natural left join b WHERE b.y IS NOT NULL",
        "SELECT count(*) FROM a JOIN b USING (k)",
        "SELECT x FROM v",
        // SQLite merges each of these views into the query before the
        // authorizer hears of the view.
        "SELECT count(*) FROM v",
        "SELECT count(*) FROM ones",
        "SELECT count(*) FROM \"Outer_Ones\"",
        "SELECT a.x FROM a JOIN b USING (k) WHERE a.x <> ?1",
        "WITH q AS (SELECT a.x FROM a JOIN b USING (k)) SELECT * FROM q",
        "SELECT (SELECT count(*) FROM a JOIN b USING (k))",
    ] {
        // Each write moves the join column of one table, which the query
        // names nowhere else.
        for write in ["UPDATE a SET k = k + 10", "UPDATE b SET k = 7"] {
            let db = joined("using");
            let run = || {
                if sql.contains("?1") {
                    db.query(sql, ["none"], values).unwrap()
                } else {
                    db.query(sql, (), values).unwrap()
                }
            };
            let before = run();
            assert_eq!(before.read_set.to_string(), "a[*]; b[*]", "{sql}");
            let elsewhere = commit(&db, "INSERT INTO other VALUES (1)");
            assert!(!before.read_set.intersects(&elsewhere), "{sql}");
            let event = commit(&db, write);
            assert_ne!(before.rows, run().rows, "{write} changes {sql}");
            assert!(
                before.read_set.intersects(&event),
                "{write} skips {sql}: {}",
                before.read_set
            );
        }
    }
}

#[test]
fn a_join_by_column_name_keeps_its_row_filters() {
    let db = joined("using-filter");
    let read_set = db
        .query(
            "SELECT b.y FROM a JOIN b USING (k) WHERE a.x = 'one'",
            (),
            values,
        )
        .unwrap()
        .read_set;
    assert_eq!(read_set.to_string(), "a[*] where x = 'one'; b[*]");
    let outside = commit(&db, "UPDATE a SET k = 5 WHERE x = 'two'");
    assert!(!read_set.intersects(&outside), "a row the filter rejects");
    let inside = commit(&db, "UPDATE a SET k = 5 WHERE x = 'one'");
    assert!(
        read_set.intersects(&inside),
        "the join column of a row it allows"
    );
}

#[test]
fn a_join_by_column_name_with_a_virtual_table_sees_every_commit() {
    let db = open(
        "using-virtual",
        "CREATE TABLE a (body, x);
         CREATE TABLE other (z);
         CREATE VIRTUAL TABLE docs USING fts5 (body);",
    );
    let read_set = db
        .query("SELECT a.x FROM a JOIN docs USING (body)", (), values)
        .unwrap()
        .read_set;
    assert!(read_set.every_commit(), "{read_set}");
    assert!(read_set.intersects(&commit(&db, "INSERT INTO other VALUES (1)")));
}

#[test]
fn reads_of_the_databases_own_state_see_every_commit() {
    let fill = "WITH RECURSIVE n (i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 2000)
                INSERT INTO t SELECT i FROM n";
    for (sql, write) in [
        (
            "SELECT user_version FROM pragma_user_version",
            "PRAGMA user_version = 7",
        ),
        ("SELECT page_count FROM pragma_page_count", fill),
        ("SELECT sum(pgsize) FROM dbstat", fill),
        (
            "SELECT count(*) FROM t JOIN pragma_table_info('t')",
            "INSERT INTO t VALUES (1)",
        ),
        ("SELECT term FROM vocab", "INSERT INTO docs VALUES ('milk')"),
    ] {
        // The shadow tables of `vocab_idx` belong to it, though their names
        // start with the name of `vocab`, which has none.
        let schema = "CREATE TABLE t (a);
             CREATE VIRTUAL TABLE docs USING fts5 (body);
             CREATE VIRTUAL TABLE vocab USING fts5vocab (docs, row);
             CREATE VIRTUAL TABLE vocab_idx USING fts5 (body);";
        // A table by this name hides the function that lists SQLite's own.
        let hides = "CREATE TABLE pragma_module_list (name);";
        for schema in [schema.to_owned(), format!("{schema}{hides}")] {
            let db = open("engine", &schema);
            let before = db.query(sql, (), values).unwrap();
            assert!(before.read_set.every_commit(), "{sql}: {}", before.read_set);
            let event = commit(&db, write);
            let after = db.query(sql, (), values).unwrap();
            assert_ne!(before.rows, after.rows, "{write} changes {sql}");
            assert!(before.read_set.intersects(&event), "{write} skips {sql}");
        }
    }
}

/// SQLite adds the module behind a pragma function when a statement first
/// names it.
#[test]
fn a_pragma_function_first_named_after_a_view_sees_every_commit() {
    let db = open(
        "late-module",
        "CREATE TABLE t (a); CREATE VIEW v AS SELECT a FROM t;",
    );
    let snapshot = db.snapshot().unwrap();
    for (sql, every_commit) in [
        ("SELECT a FROM v", false),
        ("WITH q AS (SELECT a FROM t) SELECT * FROM q", false),
        ("SELECT page_count FROM pragma_page_count", true),
        ("SELECT freelist_count FROM pragma_freelist_count", true),
    ] {
        let read_set = snapshot.query(sql, (), values).unwrap().read_set;
        assert_eq!(read_set.every_commit(), every_commit, "{sql}: {read_set}");
    }
}

/// A table or view can take a function's name, and `temp` still reaches the
/// function.
#[test]
fn a_function_whose_name_a_table_or_view_takes_sees_every_commit() {
    let fill = "INSERT INTO t WITH RECURSIVE n (i) AS
        (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 2000) SELECT i FROM n";
    for (function, column, write) in [
        (
            "pragma_user_version",
            "user_version",
            "PRAGMA user_version = 7",
        ),
        ("Pragma_Page_Count", "page_count", fill),
        ("dbstat", "sum(pgsize)", fill),
    ] {
        for taken in ["TABLE {} (x)", "VIEW {} AS SELECT 1 AS x"] {
            let taken = taken.replace("{}", function);
            let db = open("taken", &format!("CREATE TABLE t (a); CREATE {taken};"));
            let sql = format!("SELECT {column} FROM temp.{function}");
            let before = db.query(&sql, (), values).unwrap();
            let event = commit(&db, write);
            let after = db.query(&sql, (), values).unwrap();
            assert_ne!(before.rows, after.rows, "{write} changes {sql}");
            assert!(
                before.read_set.intersects(&event),
                "{taken}: {write} skips {sql}"
            );
        }
    }
}

/// SQLite's other functions see every commit, even when a table hides the
/// function that lists them.
#[test]
fn a_function_with_no_known_dependencies_sees_every_commit() {
    let db = open("tokenize", "CREATE TABLE pragma_module_list (name);");
    let sql = "SELECT token FROM fts3tokenize WHERE input = 'a b'";
    let read_set = db.query(sql, (), values).unwrap().read_set;
    assert!(read_set.every_commit(), "{read_set}");
}

#[test]
fn a_json_list_and_the_schema_table_keep_row_level_read_sets() {
    let db = open(
        "pure",
        "CREATE TABLE t (a); CREATE TABLE other (z); INSERT INTO t VALUES (1), (2), (3);",
    );
    let listed = db
        .query(
            "SELECT a FROM t WHERE a IN (SELECT value FROM json_each(?1)) ORDER BY a",
            ["[1, 3]"],
            ints,
        )
        .unwrap();
    assert_eq!(listed.rows, [1, 3]);
    let schema = db
        .query("SELECT name FROM sqlite_schema", (), values)
        .unwrap()
        .read_set;
    for read_set in [&listed.read_set, &schema] {
        assert!(!read_set.every_commit(), "{read_set}");
        let elsewhere = commit(&db, "INSERT INTO other VALUES (1)");
        assert!(!read_set.intersects(&elsewhere), "{read_set}");
    }
    assert!(
        listed
            .read_set
            .intersects(&commit(&db, "DELETE FROM t WHERE a = 3"))
    );
    assert!(schema.intersects(&commit(&db, "CREATE TABLE more (y)")));
}

#[test]
fn a_common_table_expression_keeps_a_row_level_read_set() {
    let db = open(
        "cte",
        "CREATE TABLE t (a); CREATE TABLE other (z); INSERT INTO t VALUES (1), (2);",
    );
    // SQLite keeps each of these expressions apart from the query that reads
    // it, and reports the expression's name as a table.
    for sql in [
        "WITH q AS (SELECT a FROM t LIMIT 5) SELECT count(*) FROM q",
        "WITH q AS MATERIALIZED (SELECT a FROM t) SELECT count(*) FROM q",
        "WITH RECURSIVE n (i) AS (SELECT a FROM t UNION SELECT i + 1 FROM n WHERE i < 3)
         SELECT count(*) FROM n",
    ] {
        let read_set = db.query(sql, (), ints).unwrap().read_set;
        assert!(!read_set.every_commit(), "{sql}: {read_set}");
        let elsewhere = commit(&db, "INSERT INTO other VALUES (1)");
        assert!(!read_set.intersects(&elsewhere), "{sql}: {read_set}");
        let event = commit(&db, "INSERT INTO t VALUES (7)");
        assert!(read_set.intersects(&event), "{sql}: {read_set}");
    }
}

#[test]
fn an_explain_of_a_join_by_column_name_runs() {
    let db = joined("explain");
    let result = db
        .query("EXPLAIN SELECT a.x FROM a JOIN b USING (k)", (), values)
        .unwrap();
    assert!(!result.rows.is_empty());
    assert!(!result.read_set.every_commit());
}

#[test]
fn a_nan_parameter_reads_as_the_null_sqlite_binds() {
    let db = open(
        "nan",
        "CREATE TABLE t (id INTEGER PRIMARY KEY, a REAL); INSERT INTO t VALUES (1, 1.5);",
    );
    let sql = "SELECT id FROM t WHERE a IS ?1";
    let before = db.query(sql, [f64::NAN], ints).unwrap();
    assert_eq!(before.rows, [0i64; 0]);
    assert_eq!(before.read_set.to_string(), "t[a, id] where a IS NULL");
    let event = commit(&db, "INSERT INTO t VALUES (2, NULL)");
    assert_eq!(db.query(sql, [f64::NAN], ints).unwrap().rows, [2]);
    assert!(before.read_set.intersects(&event));
    let named = db
        .query(
            "SELECT id FROM t WHERE a IS :a",
            named_params! { ":a": f64::NAN },
            ints,
        )
        .unwrap();
    assert_eq!(named.read_set.to_string(), "t[a, id] where a IS NULL");
}

#[test]
fn a_utf16_database_fails_to_open_and_stays_as_it_was() {
    let path = common::temp_db("utf16");
    let journal_mode = |path: &str| {
        sqlive::rusqlite::Connection::open(path)
            .unwrap()
            .query_row("PRAGMA journal_mode", [], |r| r.get::<_, String>(0))
            .unwrap()
    };
    sqlive::rusqlite::Connection::open(&path)
        .unwrap()
        .execute_batch("PRAGMA encoding = 'UTF-16le'; CREATE TABLE t (name TEXT);")
        .unwrap();
    match LiveDb::open(&path) {
        Err(Error::Unsupported(what)) => assert!(what.contains("UTF-16le"), "{what}"),
        Err(other) => panic!("{other}"),
        Ok(_) => panic!("a UTF-16 database opened"),
    }
    assert_eq!(journal_mode(&path), "delete");
}

#[test]
fn a_full_text_query_whose_content_is_a_view_sees_every_commit() {
    let db = open(
        "content-view",
        "CREATE TABLE items (id INTEGER PRIMARY KEY, body TEXT);
         CREATE VIEW shown AS SELECT id, body FROM items;
         CREATE VIRTUAL TABLE f USING fts5 (body, content = 'Shown', content_rowid = 'id');
         INSERT INTO items VALUES (1, 'hello');
         INSERT INTO f (rowid, body) VALUES (1, 'hello');",
    );
    let sql = "SELECT body FROM f WHERE f MATCH 'hello'";
    let before = db.query(sql, (), values).unwrap();
    assert!(before.read_set.every_commit(), "{}", before.read_set);
    let event = commit(&db, "UPDATE items SET body = 'hello there'");
    assert_ne!(before.rows, db.query(sql, (), values).unwrap().rows);
    assert!(before.read_set.intersects(&event));
}

#[test]
fn an_external_content_query_with_a_keyword_table_name_depends_on_it() {
    let db = open(
        "content-keyword",
        "CREATE TABLE key (id INTEGER PRIMARY KEY, body TEXT);
         CREATE VIRTUAL TABLE Docs USING fts5 (body, content = key, content_rowid = id);
         INSERT INTO key VALUES (1, 'hello');
         INSERT INTO Docs (rowid, body) VALUES (1, 'hello');",
    );
    let sql = "SELECT body FROM docs WHERE docs MATCH 'hello'";
    let before = db.query(sql, (), values).unwrap();
    assert!(
        before
            .read_set
            .tables()
            .any(|t| t.name().eq_ignore_ascii_case("key")),
        "{}",
        before.read_set
    );
    assert!(!before.read_set.every_commit(), "{}", before.read_set);
    let event = commit(&db, "UPDATE key SET body = 'hello there'");
    assert_ne!(before.rows, db.query(sql, (), values).unwrap().rows);
    assert!(before.read_set.intersects(&event), "{}", before.read_set);
}

#[test]
fn a_contentless_full_text_table_keeps_shadow_table_read_sets() {
    let db = open(
        "contentless",
        "CREATE TABLE other (x);
         CREATE VIRTUAL TABLE f USING fts5 (body, content = '');",
    );
    let read_set = db
        .query("SELECT rowid FROM f WHERE f MATCH 'milk'", (), ints)
        .unwrap()
        .read_set;
    assert!(!read_set.every_commit(), "{read_set}");
    assert!(!read_set.intersects(&commit(&db, "INSERT INTO other VALUES (1)")));
    assert!(read_set.intersects(&commit(&db, "INSERT INTO f (body) VALUES ('buy milk')")));
}

#[test]
fn positional_scalar_run_followed_by_named_run_resets_unbound_params_to_null() {
    let options = sqlive::Options::default().with_readers(1);
    let db = LiveDb::open_with(common::temp_db("dirty-params"), options).unwrap();
    db.write(|tx| {
        tx.execute_batch(
            "CREATE TABLE t (a INTEGER, b TEXT); INSERT INTO t VALUES (1, 'x'), (2, 'y');",
        )
    })
    .unwrap();
    let sql = "SELECT a FROM t WHERE a = :a OR :all IS NOT NULL ORDER BY a";
    // Positional scalar run leaves `dirty_params = true` in the single reader's cache.
    let both = db.query(sql, [1, 1], ints).unwrap();
    assert_eq!(both.rows, [1, 2]);
    // A subsequent named run omitting `:all` must see `:all IS NULL`.
    let one = db.query(sql, named_params! { ":a": 1 }, ints).unwrap();
    assert_eq!(one.rows, [1]);
    // A text binding followed by a partial named run also clears cleanly.
    let sql_text = "SELECT a FROM t WHERE b = :b OR :extra IS NOT NULL ORDER BY a";
    let all = db.query(sql_text, ["x", "anything"], ints).unwrap();
    assert_eq!(all.rows, [1, 2]);
    let filtered = db
        .query(sql_text, named_params! { ":b": "x" }, ints)
        .unwrap();
    assert_eq!(filtered.rows, [1]);
}

#[test]
fn empty_named_params_and_borrowed_query_params() {
    let db = open(
        "borrowed-params",
        "CREATE TABLE t (a INTEGER, b INTEGER);
         INSERT INTO t VALUES (1, 10), (2, 20), (3, 30);",
    );
    // Empty `named_params! {}` binds omitted named parameters to NULL.
    let sql_named = "SELECT a FROM t WHERE :filter IS NULL OR a = :filter ORDER BY a";
    let all = db.query(sql_named, named_params! {}, ints).unwrap();
    assert_eq!(all.rows, [1, 2, 3]);
    assert!(
        db.query(sql_named, (), ints).is_err(),
        "empty positional params still reject missing parameters"
    );

    // Borrowed `&ParamValues`, `&[i64]`, `&[i64; 2]`, and `&Vec<i64>` re-run
    // without taking ownership.
    let sql = "SELECT a FROM t WHERE a >= ?1 AND b <= ?2 ORDER BY a";
    let array = [1i64, 20];
    let array_ref: &[i64; 2] = &array;
    let slice: &[i64] = &array;
    let vec = vec![1i64, 20];
    let param_values = sqlive::ParamValues::Positional(vec![
        sqlive::Value::Integer(1),
        sqlive::Value::Integer(20),
    ]);
    assert_eq!(db.query(sql, array_ref, ints).unwrap().rows, [1, 2]);
    assert_eq!(db.query(sql, slice, ints).unwrap().rows, [1, 2]);
    assert_eq!(db.query(sql, &vec, ints).unwrap().rows, [1, 2]);
    assert_eq!(db.query(sql, &param_values, ints).unwrap().rows, [1, 2]);
    // Re-running with the same borrowed `ParamValues` works repeatedly.
    assert_eq!(db.query(sql, &param_values, ints).unwrap().rows, [1, 2]);

    // Bare keys work in `ParamValues::Named` for both execution and read sets.
    let named_bare = sqlive::ParamValues::Named(vec![("a".to_owned(), sqlive::Value::Integer(2))]);
    let res = db
        .query("SELECT a FROM t WHERE a = @a", &named_bare, ints)
        .unwrap();
    assert_eq!(res.rows, [2]);
    assert!(
        res.read_set.to_string().contains("a = 2"),
        "{}",
        res.read_set
    );

    // Owned `Snapshot` can outlive `LiveDb` and drop cleanly afterwards.
    let snap = db.snapshot().unwrap();
    drop(db);
    assert_eq!(snap.query(sql, array_ref, ints).unwrap().rows, [1, 2]);
    drop(snap);
}

#[test]
fn intersects_since_reports_hit_miss_lagged_and_future() {
    let options = Options::default().with_log_capacity(24);
    let db = LiveDb::open_with(common::temp_db("intersects-since"), options).unwrap();
    db.write(|tx| tx.execute_batch("CREATE TABLE t (room INTEGER, body TEXT);"))
        .unwrap();

    let res = db
        .query("SELECT body FROM t WHERE room = ?1", [1], |r| {
            r.get::<_, String>(0)
        })
        .unwrap();
    assert!(!db.intersects_since(&res.read_set, res.version).unwrap());

    // 18 unrelated commits (exercises the >16-event cloned path too).
    for i in 0..18 {
        db.write(|tx| {
            tx.execute(
                "INSERT INTO t (room, body) VALUES (2, ?1)",
                [format!("m{i}")],
            )
        })
        .unwrap();
    }
    let after_unrelated = db.version();
    assert!(!db.intersects_since(&res.read_set, after_unrelated).unwrap());

    // Future version returns `Error::FutureVersion`.
    assert!(matches!(
        db.intersects_since(&res.read_set, after_unrelated + 1),
        Err(sqlive::Error::FutureVersion { .. })
    ));

    // One commit touching room 1 flips `intersects_since` to `true`.
    let (_, hit_version) = db
        .write(|tx| tx.execute("INSERT INTO t (room, body) VALUES (1, 'hit')", []))
        .unwrap();
    assert!(db.intersects_since(&res.read_set, hit_version).unwrap());

    // An `every_commit` read set intersects any newer commit.
    let meta = db
        .query("SELECT version FROM _sqlive_meta", (), ints)
        .unwrap();
    let (_, next_v) = db
        .write(|tx| tx.execute("INSERT INTO t (room, body) VALUES (99, 'other')", []))
        .unwrap();
    assert!(db.intersects_since(&meta.read_set, next_v).unwrap());

    // Overflow the 24-event log past `res.version` so checking returns `Lagged`.
    for i in 0..30 {
        db.write(|tx| tx.execute("INSERT INTO t (room, body) VALUES (3, ?1)", [i]))
            .unwrap();
    }
    assert!(matches!(
        db.intersects_since(&res.read_set, db.version()),
        Err(sqlive::Error::Lagged { .. })
    ));
}

#[test]
fn cached_names_bind_the_same_slots_as_sqlite() -> sqlive::Result<()> {
    let db = open(
        "named-slots",
        "CREATE TABLE t(a, b, c, d); INSERT INTO t VALUES(1,2,3,4);",
    );
    assert!(
        db.query("SELECT #x", named_params! {"#x": 1}, ints)
            .is_err()
    );
    let sql = "SELECT a FROM t WHERE a=@x AND b=:x AND c=$x AND d=?4";
    let named = named_params! {":x": 2, "$x": 3, "?4": 4, "@x": 1};
    let result = db.query(sql, named, ints)?;
    assert_eq!(result.rows, [1]);
    assert_eq!(result.read_set, db.query(sql, [1, 2, 3, 4], ints)?.read_set);
    let partial = db.query(sql, named_params! {"@x": 1, "$x": 3, "?4": 4}, ints)?;
    assert!(partial.rows.is_empty());
    assert!(!partial.read_set.reads_rows_of("t"));
    assert!(db.query(sql, named_params! {"?1": 1}, ints).is_err());
    assert!(db.query(sql, named_params! {"absent": 1}, ints).is_err());
    // A bare `x` could mean any of the three, on a cached statement too.
    for _ in 0..2 {
        assert!(
            db.query(sql, named_params! {"x": 1, "?4": 4}, ints)
                .is_err()
        );
    }
    let bare = "SELECT a FROM t WHERE a = @x AND b = :y";
    for _ in 0..2 {
        assert_eq!(
            db.query(bare, named_params! {"x": 1, "y": 2}, ints)?.rows,
            [1]
        );
    }
    Ok(())
}

#[test]
fn wide_rows_keep_table_order_and_find_mixed_case_columns() -> sqlive::Result<()> {
    let columns = (0..64)
        .rev()
        .map(|i| format!("Col{i}"))
        .collect::<Vec<_>>()
        .join(",");
    let db = open(
        "wide",
        &format!("CREATE TABLE t({columns}, extra, v AS (Col0+1)); INSERT INTO t DEFAULT VALUES;"),
    );
    let read = db
        .query(&format!("SELECT {columns} FROM t"), (), |_| Ok(()))?
        .read_set;
    let virtual_read = db.query("SELECT v FROM t", (), |_| Ok(()))?.read_set;
    let event = commit(&db, "UPDATE t SET extra = 9");
    assert!(!read.intersects(&event));
    assert!(virtual_read.intersects(&event));
    let event = commit(&db, "UPDATE t SET Col0=7, Col63=8");
    assert!(read.intersects(&event));
    let row = event.changes[0].new.as_ref().unwrap();
    assert_eq!(row.columns()[0], "Col63");
    assert_eq!(row.get("cOl63"), Some(&Value::Integer(8)));
    assert_eq!(row.get("COL0"), Some(&Value::Integer(7)));
    assert_eq!(row.get("col64"), None);
    assert_eq!(row.get("v"), None);
    Ok(())
}

#[test]
fn concurrent_snapshots_use_their_own_schema_for_each_query() -> sqlive::Result<()> {
    let db = open(
        "reader-catalog",
        "CREATE TABLE t(a); INSERT INTO t VALUES(1); CREATE VIEW v AS SELECT * FROM t;",
    );
    let old = db.snapshot()?;
    let other = db.snapshot()?;
    let sql = "SELECT * FROM v";
    assert_eq!(other.query(sql, (), values)?.rows[0].len(), 1);
    drop(other);
    commit(&db, "ALTER TABLE t ADD COLUMN b DEFAULT 2");
    let current = db.snapshot()?;
    let new = current.query(sql, (), values)?;
    assert_eq!(new.rows[0].len(), 2);
    assert_eq!(old.query(sql, (), values)?.rows[0].len(), 1);
    drop(old);
    let another = db.query(sql, (), values)?;
    assert_eq!(another.read_set, new.read_set);
    assert!(
        another
            .read_set
            .intersects(&commit(&db, "UPDATE t SET b=3"))
    );
    Ok(())
}

#[test]
fn a_log_hit_on_either_side_of_the_prefix_counts() -> sqlive::Result<()> {
    let db = open("log-prefix", "CREATE TABLE t(x)");
    let snapshot = db.snapshot()?;
    for i in 1..=40 {
        db.write(|tx| tx.execute("INSERT INTO t VALUES(?1)", [i]))?;
    }
    for i in [1, 16, 17, 40, 41] {
        let rs = snapshot
            .query("SELECT * FROM t WHERE x=?1", [i], ints)?
            .read_set;
        assert_eq!(db.intersects_since(&rs, db.version())?, i <= 40);
    }
    Ok(())
}

#[test]
fn a_new_reader_uses_the_new_collation_after_recreating_a_table() -> sqlive::Result<()> {
    let db = open(
        "reader-collation",
        "CREATE TABLE t(name TEXT COLLATE BINARY)",
    );
    let old = db.snapshot()?;
    commit(
        &db,
        "DROP TABLE t; CREATE TABLE t(name TEXT COLLATE NOCASE)",
    );
    let sql = "SELECT name FROM t WHERE name = 'a'";
    let now = db.query(sql, (), values)?;
    let event = commit(&db, "INSERT INTO t VALUES ('A')");
    assert_ne!(db.query(sql, (), values)?.rows, now.rows);
    assert!(now.read_set.intersects(&event));
    assert!(old.query(sql, (), values)?.rows.is_empty());
    Ok(())
}
