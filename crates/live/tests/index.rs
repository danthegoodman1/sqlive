//! `ReadSetIndex` against brute force: for random read sets and events,
//! `affected` returns exactly the keys whose read set intersects the event.

mod common;

use sqlive::rusqlite::params_from_iter;
use sqlive::rusqlite::types::Value;
use sqlive::{CommitEvent, LiveDb, ReadSet, ReadSetIndex, ReadSetStore};
use std::collections::BTreeMap;

/// A small deterministic PRNG, so a failure replays.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }

    fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        &items[self.below(items.len())]
    }
}

fn value(rng: &mut Rng) -> Value {
    match rng.below(8) {
        0 => Value::Null,
        1..=3 => Value::Integer(rng.below(6) as i64),
        4 => Value::Real(*rng.pick(&[0.0, -0.0, 1.0, 2.5])),
        5 | 6 => Value::Text(rng.pick(&["a", "A", "b", "a ", "B", "é"]).to_string()),
        _ => Value::Blob(rng.pick(&[&b"a"[..], b"b"]).to_vec()),
    }
}

/// A query over `t` or `u` that the analysis narrows in most of its forms.
fn query(rng: &mut Rng) -> (String, Vec<Value>) {
    let table = *rng.pick(&["t", "u"]);
    let column = *rng.pick(&["a", "b", "c"]);
    let mut params = Vec::new();
    let mut param = |rng: &mut Rng| {
        params.push(value(rng));
        format!("?{}", params.len())
    };
    let filter = match rng.below(15) {
        0..=2 => format!("{column} = {}", param(rng)),
        3 => format!("{column} IN ({}, {})", param(rng), param(rng)),
        4 => format!("{column} > {}", param(rng)),
        5 => format!("{column} <= {}", param(rng)),
        6 => format!("{column} BETWEEN {} AND {}", param(rng), param(rng)),
        7 => format!("{column} IS NULL"),
        8 => format!("{column} = {} COLLATE NOCASE", param(rng)),
        9 => format!("{column} = {} OR {column} IS NULL", param(rng)),
        10 => format!("{column} IS NOT NULL AND a = {}", param(rng)),
        11 => format!("a = {} AND b IS {}", param(rng), param(rng)),
        12 => format!("b = {} COLLATE RTRIM AND c = {}", param(rng), param(rng)),
        13 => format!(
            "c IS {} AND a = {} AND b = {}",
            param(rng),
            param(rng),
            param(rng)
        ),
        _ => "1".to_owned(),
    };
    let tail = match rng.below(4) {
        0 => format!(
            " ORDER BY {column}{} , rowid LIMIT {}",
            rng.pick(&["", " DESC", " DESC NULLS FIRST", " NULLS LAST"]),
            1 + rng.below(4)
        ),
        _ => String::new(),
    };
    (
        format!("SELECT * FROM {table} WHERE {filter}{tail}"),
        params,
    )
}

fn write(rng: &mut Rng) -> (String, Vec<Value>) {
    let table = *rng.pick(&["t", "u"]);
    match rng.below(5) {
        0 | 1 => (
            format!("INSERT INTO {table} (a, b, c) VALUES (?1, ?2, ?3)"),
            vec![value(rng), value(rng), value(rng)],
        ),
        2 => (
            format!(
                "UPDATE {table} SET {} = ?1 WHERE rowid = (SELECT rowid FROM {table} ORDER BY rowid LIMIT 1 OFFSET ?2)",
                rng.pick(&["a", "b", "c"])
            ),
            vec![value(rng), Value::Integer(rng.below(30) as i64)],
        ),
        3 => (
            format!(
                "DELETE FROM {table} WHERE rowid = (SELECT rowid FROM {table} ORDER BY rowid LIMIT 1 OFFSET ?1)"
            ),
            vec![Value::Integer(rng.below(30) as i64)],
        ),
        _ => (
            format!("UPDATE {table} SET c = ?1 WHERE a = ?2"),
            vec![value(rng), value(rng)],
        ),
    }
}

fn commit(db: &LiveDb, sql: &str, params: &[Value]) -> CommitEvent {
    commit_all(db, &[(sql.to_owned(), params.to_vec())])
}

/// The event of one transaction that runs every statement.
fn commit_all(db: &LiveDb, statements: &[(String, Vec<Value>)]) -> CommitEvent {
    let ((), version) = db
        .write(|tx| {
            for (sql, params) in statements {
                tx.execute(sql, params_from_iter(params))?;
            }
            Ok(())
        })
        .unwrap();
    let event = db
        .changes_since(version - 1)
        .unwrap()
        .try_next()
        .unwrap()
        .unwrap();
    event.as_ref().clone()
}

#[test]
fn colliding_equality_keys_still_check_the_original_values() {
    use std::hash::{DefaultHasher, Hash, Hasher};
    // Binary text uses its hash and an integer uses its bits. Force a shared
    // bucket across storage classes without depending on any particular hash.
    let mut h = DefaultHasher::new();
    "dan".hash(&mut h);
    let number = Value::Integer(h.finish() as i64);
    let text = Value::Text("dan".into());
    let db = common::open("index-collision", "CREATE TABLE t(x)");
    let select = |value: &Value| {
        let set = db
            .query("SELECT x FROM t WHERE x = ?", vec![value.clone()], |_| {
                Ok(())
            })
            .unwrap()
            .read_set;
        ReadSet::from_bytes(&set.to_bytes()).unwrap()
    };
    let mut index = ReadSetIndex::new();
    index.insert(1, select(&number));
    index.insert(2, select(&text));
    let insert =
        |value: &Value| commit(&db, "INSERT INTO t VALUES (?)", std::slice::from_ref(value));
    assert_eq!(index.affected(&insert(&text)).collect::<Vec<_>>(), [2]);
    assert_eq!(index.affected(&insert(&number)).collect::<Vec<_>>(), [1]);
    index.insert(1, select(&text));
    assert_eq!(index.affected(&insert(&number)).count(), 0);
    assert_eq!(index.affected(&insert(&text)).collect::<Vec<_>>(), [1, 2]);
    index.remove(&2);
    assert_eq!(index.affected(&insert(&text)).collect::<Vec<_>>(), [1]);
}

#[test]
fn affected_matches_testing_every_read_set() {
    let db = common::open(
        "index",
        "CREATE TABLE t (a, b TEXT COLLATE NOCASE, c);
         CREATE TABLE u (a INTEGER, b TEXT, c REAL);",
    );
    let mut rng = Rng(0x1dec_0de5_eed5_0001);
    for _ in 0..40 {
        let (sql, params) = write(&mut rng);
        commit(&db, &sql, &params);
    }
    let mut index = ReadSetIndex::new();
    let path = common::temp_db("persistent");
    let mut store = ReadSetStore::open(&path).unwrap();
    let name = |id| format!("{id:02}");
    let mut brute: BTreeMap<u32, ReadSet> = BTreeMap::new();
    let (mut events, mut hits, mut batches, mut already_seen) = (0, 0, 0, 0);
    let mut earlier: Option<CommitEvent> = None;
    for step in 0..2000 {
        if step % 113 == 0 {
            store.flush().unwrap();
            drop(store);
            store = ReadSetStore::open(&path).unwrap();
        }
        match rng.below(10) {
            // Subscribe, or re-run a subscription and replace its read set.
            0..=3 => {
                let key = rng.below(60) as u32;
                let (sql, params) = query(&mut rng);
                let read_set = db.query(&sql, params, |_| Ok(())).unwrap().read_set;
                store
                    .set(&name(key), std::slice::from_ref(&read_set))
                    .unwrap();
                index.insert(key, read_set.clone());
                brute.insert(key, read_set);
            }
            4 => {
                let key = rng.below(60) as u32;
                store.set(&name(key), &[]).unwrap();
                assert_eq!(index.remove(&key).is_some(), brute.remove(&key).is_some());
            }
            _ => {
                // One statement, or a transaction of several across both
                // tables.
                let statements: Vec<(String, Vec<Value>)> = match rng.below(3) {
                    0 => (0..2 + rng.below(6)).map(|_| write(&mut rng)).collect(),
                    _ => vec![write(&mut rng)],
                };
                let event = commit_all(&db, &statements);
                let intersecting = |event: &CommitEvent| -> Vec<u32> {
                    brute
                        .iter()
                        .filter(|(_, read_set)| read_set.intersects(event))
                        .map(|(key, _)| *key)
                        .collect()
                };
                let found: Vec<u32> = index.affected(&event).collect();
                assert_eq!(found, intersecting(&event), "step {step}: {event:?}");
                assert_eq!(
                    store.affected(&event).unwrap(),
                    found.iter().copied().map(name).collect::<Vec<_>>()
                );
                events += 1;
                hits += found.len();
                batches += usize::from(event.changes.len() > 1);
                // An event some read sets already reflect affects only the
                // older ones.
                if let Some(earlier) = &earlier {
                    let expected = intersecting(earlier);
                    let found: Vec<u32> = index.affected(earlier).collect();
                    assert_eq!(found, expected, "step {step}: {earlier:?}");
                    assert_eq!(
                        store.affected(earlier).unwrap(),
                        expected.iter().copied().map(name).collect::<Vec<_>>()
                    );
                    already_seen += brute
                        .values()
                        .filter(|read_set| read_set.version() >= earlier.version)
                        .count();
                }
                if rng.below(8) == 0 || earlier.is_none() {
                    earlier = Some(event);
                }
            }
        }
        assert_eq!(index.len(), brute.len());
    }
    let schema = commit(&db, "CREATE TABLE v (x)", &[]);
    assert_eq!(index.affected(&schema).count(), index.len());
    assert_eq!(store.affected(&schema).unwrap().len(), index.len());
    assert!(
        events > 500 && hits > 0 && batches > 100 && already_seen > 0,
        "{events} events, {hits} hits, {batches} batches, {already_seen} read sets past an event"
    );
}

#[test]
fn affected_covers_missing_columns_lossy_text_and_every_commit() {
    let db = common::open(
        "index-edges",
        "CREATE TABLE g (a INTEGER, b TEXT, v GENERATED ALWAYS AS (a + 1) VIRTUAL);
         INSERT INTO g (a, b) VALUES (1, CAST(x'ff' AS TEXT));",
    );
    let mut index = ReadSetIndex::new();
    let queries = [
        // Rows leave out the virtual column, so any change may match.
        "SELECT * FROM g WHERE v = 5",
        // Text that is not UTF-8 reads lossily, so it may match anything.
        "SELECT * FROM g WHERE b = 'x'",
        "SELECT version FROM _sqlive_meta",
        "SELECT * FROM g WHERE a = 7",
    ];
    for (key, sql) in queries.iter().enumerate() {
        index.insert(key, db.query(sql, (), |_| Ok(())).unwrap().read_set);
    }
    let found = |index: &ReadSetIndex<usize>, event: &CommitEvent| {
        index.affected(event).collect::<Vec<_>>()
    };
    assert_eq!(
        found(
            &index,
            &commit(
                &db,
                "INSERT INTO g (a, b) VALUES (?1, 'y')",
                &[Value::Integer(4)]
            )
        ),
        [0, 2]
    );
    assert_eq!(
        found(
            &index,
            &commit(&db, "UPDATE g SET b = CAST(x'fe' AS TEXT) WHERE a = 1", &[])
        ),
        [0, 1, 2]
    );
    assert_eq!(
        found(
            &index,
            &commit(&db, "INSERT INTO g (a, b) VALUES (7, 'z')", &[])
        ),
        [0, 2, 3]
    );
    index.remove(&0);
    index.remove(&2);
    assert_eq!(
        found(
            &index,
            &commit(&db, "INSERT INTO g (a, b) VALUES (8, 'z')", &[])
        ),
        Vec::<usize>::new()
    );
    assert_eq!(index.len(), 2);
}

#[test]
fn intervals_handle_overlapping_inverted_lossy_and_missing_columns() {
    let db = common::open(
        "index-intervals",
        "CREATE TABLE r (a INTEGER, b TEXT COLLATE NOCASE, v GENERATED ALWAYS AS (a + 1) VIRTUAL);
         INSERT INTO r (a, b) VALUES (1, 'm'), (10, 'z');",
    );
    let mut index = ReadSetIndex::new();
    let mut brute: BTreeMap<u32, ReadSet> = BTreeMap::new();
    let queries = [
        // Overlapping integer intervals.
        "SELECT * FROM r WHERE a BETWEEN 1 AND 10",
        "SELECT * FROM r WHERE a >= 5 AND a <= 15",
        "SELECT * FROM r WHERE a > 5 AND a < 10",
        "SELECT * FROM r WHERE a < 10 AND a >= 5",
        // A bound on a different column or collation cannot close the range.
        "SELECT * FROM r WHERE a >= 5 AND v < 6",
        "SELECT * FROM r WHERE b >= 'b' AND b COLLATE BINARY < 'b'",
        // Disjoint high interval.
        "SELECT * FROM r WHERE a BETWEEN 20 AND 30",
        // Inverted interval: matches no normal row, but lossy/missing still matches.
        "SELECT * FROM r WHERE a BETWEEN 15 AND 5",
        "SELECT * FROM r WHERE b > 'z' AND b < 'a'",
        "SELECT * FROM r WHERE v < 5 AND v >= 15",
        // Text interval under NOCASE.
        "SELECT * FROM r WHERE b BETWEEN 'b' AND 'f'",
        // Virtual column interval (column omitted from RowChange).
        "SELECT * FROM r WHERE v BETWEEN 5 AND 10",
    ];
    for (key, sql) in queries.iter().enumerate() {
        let rs = db.query(sql, (), |_| Ok(())).unwrap().read_set;
        index.insert(key as u32, rs.clone());
        brute.insert(key as u32, rs);
    }

    let check = |index: &ReadSetIndex<u32>, brute: &BTreeMap<u32, ReadSet>, event: &CommitEvent| {
        let expected: Vec<u32> = brute
            .iter()
            .filter(|(_, rs)| rs.intersects(event))
            .map(|(k, _)| *k)
            .collect();
        let got: Vec<u32> = index.affected(event).collect();
        assert_eq!(got, expected, "event: {event:?}");
    };

    for (sql, params) in [
        (
            "INSERT INTO r (a, b) VALUES (?1, ?2)",
            vec![Value::Integer(0), Value::Text("a".into())],
        ),
        (
            "INSERT INTO r (a, b) VALUES (?1, ?2)",
            vec![Value::Integer(5), Value::Text("C".into())],
        ),
        (
            "INSERT INTO r (a, b) VALUES (?1, ?2)",
            vec![Value::Integer(7), Value::Text("f".into())],
        ),
        (
            "INSERT INTO r (a, b) VALUES (?1, ?2)",
            vec![Value::Integer(10), Value::Text("g".into())],
        ),
        (
            "INSERT INTO r (a, b) VALUES (?1, ?2)",
            vec![Value::Integer(15), Value::Text("z".into())],
        ),
        (
            "INSERT INTO r (a, b) VALUES (?1, ?2)",
            vec![Value::Integer(25), Value::Text("d".into())],
        ),
        (
            "INSERT INTO r (a, b) VALUES (?1, ?2)",
            vec![Value::Integer(100), Value::Text("z".into())],
        ),
        (
            "INSERT INTO r (a, b) VALUES (?1, CAST(x'fe' AS TEXT))",
            vec![Value::Integer(100)],
        ),
    ] {
        let event = commit(&db, sql, &params);
        check(&index, &brute, &event);
    }

    // Remove half the intervals and verify the remaining ones still match.
    for key in (0..queries.len() as u32).step_by(2) {
        assert!(index.remove(&key).is_some());
        brute.remove(&key);
    }
    for val in [1, 5, 7, 15, 25, 100] {
        let event = commit(
            &db,
            "INSERT INTO r (a, b) VALUES (?1, 'd')",
            &[Value::Integer(val)],
        );
        check(&index, &brute, &event);
    }
}

#[test]
fn reinsert_churn_and_bucket_transitions_match_brute_force() {
    let db = common::open(
        "index-churn",
        "CREATE TABLE c (room INTEGER, ts INTEGER, body TEXT);
         INSERT INTO c (room, ts, body) VALUES
           (1, 1, 'a'), (1, 2, 'b'), (1, 3, 'c'),
           (2, 1, 'a'), (2, 2, 'b'), (2, 3, 'c');",
    );
    let mut index = ReadSetIndex::new();
    let mut brute: BTreeMap<u32, ReadSet> = BTreeMap::new();

    // Unique-key buckets (Bucket::One) -> shared (Bucket::Many) -> back to Bucket::One.
    for (key, room) in [(0u32, 1i64), (1, 2), (2, 3)] {
        let rs = db
            .query(
                "SELECT * FROM c WHERE room = ?1 ORDER BY ts DESC LIMIT 2",
                [room],
                |_| Ok(()),
            )
            .unwrap()
            .read_set;
        index.insert(key, rs.clone());
        brute.insert(key, rs);
    }
    // Share room 1 with a second subscription (One -> Many).
    let rs = db
        .query(
            "SELECT * FROM c WHERE room = ?1 ORDER BY ts DESC LIMIT 2",
            [1i64],
            |_| Ok(()),
        )
        .unwrap()
        .read_set;
    index.insert(3, rs.clone());
    brute.insert(3, rs);

    // Same-anchor re-insert: a new row shifts the LIMIT window of key 0 while
    // keeping `room = 1` as its anchor.
    let e1 = commit(
        &db,
        "INSERT INTO c (room, ts, body) VALUES (1, 10, 'd')",
        &[],
    );
    assert_eq!(index.affected(&e1).collect::<Vec<_>>(), vec![0, 3]);
    let shifted = db
        .query(
            "SELECT * FROM c WHERE room = ?1 ORDER BY ts DESC LIMIT 2",
            [1i64],
            |_| Ok(()),
        )
        .unwrap()
        .read_set;
    index.insert(0, shifted.clone());
    brute.insert(0, shifted);

    // A row below the new window boundary (ts = 2 < 3) still affects key 3
    // (old window >= 2) but no longer affects key 0 (new window >= 3).
    let e2 = commit(
        &db,
        "INSERT INTO c (room, ts, body) VALUES (1, 2, 'old')",
        &[],
    );
    assert_eq!(index.affected(&e2).collect::<Vec<_>>(), vec![3]);

    // Changed-anchor re-insert: move key 3 from room = 1 to room = 2 (Many -> One on room 1,
    // One -> Many on room 2).
    let moved = db
        .query("SELECT * FROM c WHERE room = ?1", [2i64], |_| Ok(()))
        .unwrap()
        .read_set;
    index.insert(3, moved.clone());
    brute.insert(3, moved);

    // Remove key 1 (Many -> One on room 2) and key 2 (One -> empty on room 3),
    // then reuse freed slots with range & interval queries.
    index.remove(&1);
    brute.remove(&1);
    index.remove(&2);
    brute.remove(&2);

    let interval = db
        .query("SELECT * FROM c WHERE ts BETWEEN 5 AND 15", (), |_| Ok(()))
        .unwrap()
        .read_set;
    index.insert(10, interval.clone());
    brute.insert(10, interval);

    let from = db
        .query("SELECT * FROM c WHERE ts >= 20", (), |_| Ok(()))
        .unwrap()
        .read_set;
    index.insert(11, from.clone());
    brute.insert(11, from);

    for (room, ts) in [(1, 100), (2, 1), (3, 10), (4, 25), (1, 1)] {
        let event = commit(
            &db,
            "INSERT INTO c (room, ts, body) VALUES (?1, ?2, 'x')",
            &[Value::Integer(room), Value::Integer(ts)],
        );
        let expected: Vec<u32> = brute
            .iter()
            .filter(|(_, rs)| rs.intersects(&event))
            .map(|(k, _)| *k)
            .collect();
        let got: Vec<u32> = index.affected(&event).collect();
        assert_eq!(got, expected, "room={room}, ts={ts}");
    }
}

#[test]
fn compound_keys_recheck_both_images_and_unknown_columns() -> sqlive::Result<()> {
    let db = common::open(
        "index-compound",
        "CREATE TABLE t (a, b TEXT COLLATE NOCASE, c TEXT COLLATE RTRIM, v AS (a + 1));",
    );
    let queries = [
        "SELECT * FROM t WHERE a = 1.0 AND b = 'A' AND c IS 'r '",
        "SELECT * FROM t WHERE a = 2 AND b = 'b' AND c = 's'",
        "SELECT * FROM t WHERE a = 1 AND b = 'z'",
        "SELECT * FROM t WHERE b = 'z' AND a = 1",
        "SELECT * FROM t WHERE a = 1 AND v = 100",
        "SELECT * FROM t WHERE v = 100 AND a = 2",
        "SELECT * FROM t WHERE a = 1 AND b = 'A' AND c > 'z'",
        "SELECT * FROM t WHERE a = 1 AND b = 'A' UNION ALL SELECT * FROM t WHERE a = 2 AND b = 'b'",
    ];
    let mut index = ReadSetIndex::new();
    let mut brute = BTreeMap::new();
    let mut store = ReadSetStore::open(":memory:")?;
    for (key, sql) in queries.iter().enumerate() {
        let rs = db.query(sql, (), |_| Ok(()))?.read_set;
        index.insert(key, ReadSet::from_bytes(&rs.to_bytes())?);
        store.set(&key.to_string(), std::slice::from_ref(&rs))?;
        brute.insert(key, rs);
    }
    for (sql, expected) in [
        ("INSERT INTO t VALUES (1, 'a', 'r')", vec![0, 4, 7]),
        ("UPDATE t SET a=2, b='B', c='s  '", vec![0, 1, 4, 5, 7]),
        (
            "UPDATE t SET a=1, b=CAST(x'ff' AS TEXT), c='r'",
            vec![0, 1, 2, 3, 4, 5, 7],
        ),
        ("DELETE FROM t", vec![0, 2, 3, 4, 7]),
    ] {
        let event = commit(&db, sql, &[]);
        let hits = brute
            .iter()
            .filter(|(_, rs)| rs.intersects(&event))
            .map(|(&k, _)| k)
            .collect::<Vec<_>>();
        assert_eq!(hits, expected, "{sql}");
        assert_eq!(
            store.affected(&event)?,
            expected.iter().map(usize::to_string).collect::<Vec<_>>(),
            "{sql}"
        );
        assert_eq!(index.affected(&event).collect::<Vec<_>>(), hits, "{sql}");
    }
    // Drop multiple compound registrations, then reuse those slots.
    for key in [7, 1, 0] {
        index.remove(&key);
    }
    index.insert(0, db.query("SELECT 1", (), |_| Ok(()))?.read_set);
    let whole = CommitEvent {
        version: db.version() + 1,
        schema_changed: false,
        changes: vec![],
        whole_tables: vec!["T".into()],
    };
    assert_eq!(index.affected(&whole).collect::<Vec<_>>(), [2, 3, 4, 5, 6]);
    Ok(())
}

#[test]
fn projection_changes_invalidate_the_shared_column_check() -> sqlive::Result<()> {
    let db = common::open(
        "index-projection",
        "CREATE TABLE t(tenant, room, title, seen); INSERT INTO t VALUES (1, 2, 'x', 0);",
    );
    for suffix in ["", " WHERE tenant=1", " WHERE tenant=1 AND room=2"] {
        let read = |column: &str| {
            db.query(&format!("SELECT {column} FROM t{suffix}"), (), |_| Ok(()))
                .unwrap()
                .read_set
        };
        let mut index = ReadSetIndex::new();
        let title = read("title");
        for id in (0..150).rev() {
            index.insert(id, title.clone());
        }
        let unseen = commit(&db, "UPDATE t SET seen=seen+1", &[]);
        assert_eq!(index.affected(&unseen).count(), 0);
        index.insert(57, read("seen"));
        assert_eq!(index.affected(&unseen).count(), 0);
        let seen = commit(&db, "UPDATE t SET seen=seen+1", &[]);
        assert_eq!(index.affected(&seen).collect::<Vec<_>>(), [57]);
        let both = commit(&db, "UPDATE t SET title=title||'x', seen=seen+1", &[]);
        assert!(index.affected(&both).eq(0..150));
    }
    Ok(())
}

#[test]
fn a_large_suffix_can_match_after_trimming() -> sqlive::Result<()> {
    let db = common::open("index-rtrim", "CREATE TABLE t(k, body TEXT COLLATE RTRIM)");
    let long = format!("x{}", " ".repeat(8192));
    let mut index = ReadSetIndex::new();
    for (key, value) in ["x", "y", &long].iter().enumerate() {
        index.insert(
            key,
            db.query(
                "SELECT k FROM t WHERE k=1 AND body=?1",
                [*value],
                |_| Ok(()),
            )?
            .read_set,
        );
    }
    let insert = commit(&db, "INSERT INTO t VALUES(1, ?1)", &[Value::Text(long)]);
    assert_eq!(index.affected(&insert).collect::<Vec<_>>(), [0, 2]);
    let insert = commit(&db, "INSERT INTO t VALUES(1, 'x')", &[]);
    assert_eq!(index.affected(&insert).collect::<Vec<_>>(), [0, 2]);
    Ok(())
}

#[test]
fn large_buckets_check_later_rows_and_flush_on_a_change_of_key() -> sqlive::Result<()> {
    let db = common::open(
        "index-groups",
        "CREATE TABLE t(room, n, body, seen);
         INSERT INTO t VALUES (1,1,'a',0), (1,2,'b',0), (1,3,'c',0), (2,4,'d',0), (1,5,'e',0);",
    );
    let mut index = ReadSetIndex::new();
    for id in 0..200 {
        let room = 1 + id % 2;
        let from = 1 + id % 6;
        let read = db.query(
            "SELECT body FROM t WHERE room=? AND n>=?",
            [room, from],
            |_| Ok(()),
        )?;
        index.insert(id, read.read_set);
    }
    let event = commit_all(
        &db,
        &[
            ("UPDATE t SET seen=1 WHERE n=1".into(), vec![]),
            (
                "UPDATE t SET body='new' WHERE n BETWEEN 2 AND 4".into(),
                vec![],
            ),
            ("UPDATE t SET room=2 WHERE n=5".into(), vec![]),
        ],
    );
    let expected: Vec<_> = (0..200)
        .filter(|id| index.get(id).unwrap().intersects(&event))
        .collect();
    assert!(!expected.is_empty() && expected.len() < index.len());
    assert_eq!(index.affected(&event).collect::<Vec<_>>(), expected);
    Ok(())
}

#[test]
fn store_handles_several_reads_per_key_and_discards_unflushed_changes() -> sqlive::Result<()> {
    let db = common::open("owner", "CREATE TABLE items(k, body)");
    let path = common::temp_db("private");
    let read = |k| {
        db.query("SELECT body FROM items WHERE k=?", [k], |_| Ok(()))
            .unwrap()
            .read_set
    };
    let (a, b, c) = (read(1), read(2), read(3));
    let mut store = ReadSetStore::open(&path)?;
    store.set("both", &[a.clone(), b.clone()])?;
    store.set("first", &[a])?;
    store.flush()?;
    let event = commit(&db, "INSERT INTO items VALUES(1,'one'), (2,'two')", &[]);
    assert_eq!(store.affected(&event)?, ["both", "first"]);
    store.set("both", &[c])?;
    store.set("first", &[])?;
    assert!(store.affected(&event)?.is_empty());
    drop(store);
    let mut store = ReadSetStore::open(&path)?;
    assert_eq!(store.affected(&event)?, ["both", "first"]);
    store.set("both", &[read(2)])?;
    store.set("first", &[])?;
    store.flush()?;
    drop(store);
    let store = ReadSetStore::open(&path)?;
    assert!(store.affected(&event)?.is_empty());
    let whole = CommitEvent {
        version: db.version() + 1,
        schema_changed: false,
        changes: vec![],
        whole_tables: vec!["ITEMS".into()],
    };
    assert_eq!(store.affected(&whole)?, ["both"]);
    drop(store);
    let conn = sqlive::rusqlite::Connection::open(&path)?;
    conn.execute("UPDATE entries SET data=x'00'", [])?;
    drop(conn);
    assert!(matches!(
        ReadSetStore::open(path)?.affected(&whole),
        Err(sqlive::Error::InvalidReadSet)
    ));
    Ok(())
}

#[test]
fn store_decodes_only_candidates_and_rolls_back_a_failed_batch() -> sqlive::Result<()> {
    let db = common::open("selective", "CREATE TABLE items(k INTEGER)");
    let path = common::temp_db("candidates");
    let point = db
        .query("SELECT k FROM items WHERE k=7", (), |_| Ok(()))?
        .read_set;
    let range = db
        .query(
            "SELECT k FROM items WHERE k BETWEEN 100 AND 110",
            (),
            |_| Ok(()),
        )?
        .read_set;
    let mut store = ReadSetStore::open(&path)?;
    store.set("seven", std::slice::from_ref(&point))?;
    store.set("far", &[range])?;
    store.flush()?;
    drop(store);

    let conn = sqlive::rusqlite::Connection::open(&path)?;
    conn.execute_batch(
        "UPDATE entries SET data=x'00' WHERE name='far';
         CREATE TRIGGER fail BEFORE INSERT ON entries BEGIN SELECT RAISE(ABORT, 'full'); END;",
    )?;
    drop(conn);
    let mut store = ReadSetStore::open(&path)?;
    store.set("seven", &[])?;
    assert!(store.set("other", &[point]).is_err());
    let event = commit(&db, "INSERT INTO items VALUES (7)", &[]);
    assert_eq!(store.affected(&event)?, ["seven"]);
    let event = commit(&db, "INSERT INTO items VALUES (101)", &[]);
    assert!(matches!(
        store.affected(&event),
        Err(sqlive::Error::InvalidReadSet)
    ));
    Ok(())
}

#[test]
fn store_batches_probe_both_images_and_all_range_endpoints() -> sqlive::Result<()> {
    let db = common::open(
        "ranges",
        "CREATE TABLE t(k, u, body); INSERT INTO t VALUES (-5, 7, 'old')",
    );
    let mut store = ReadSetStore::open(":memory:")?;
    let mut held = BTreeMap::new();
    for k in -32..=32 {
        for condition in [
            "k=?",
            "k>=?",
            "k<=?",
            "k= ? AND u=7",
            "k BETWEEN ?1 AND ?2",
            "k>=?1 AND k<?2",
            "k IN (?1,?2)",
        ] {
            let mut params = vec![k];
            if condition.contains("?2") {
                params.push(k + 5);
            }
            let sql = format!("SELECT body FROM t WHERE {condition}");
            let set = db.query(&sql, params, |_| Ok(()))?.read_set;
            let name = format!("{condition}{k}");
            store.set(&name, std::slice::from_ref(&set))?;
            held.insert(name, set);
        }
    }
    store.flush()?;
    for sql in [
        "UPDATE t SET k=17 WHERE k=-5",
        "INSERT INTO t VALUES(16,7,'a'),(0,7,'b'),(-17,7,'c'),(25.5,7,'d')",
        "UPDATE t SET body='new', k=k+1",
        "DELETE FROM t",
    ] {
        let e = commit(&db, sql, &[]);
        let expected: Vec<_> = held
            .iter()
            .filter(|(_, rs)| rs.intersects(&e))
            .map(|(k, _)| k.clone())
            .collect();
        assert_eq!(store.affected(&e)?, expected, "{sql}");
    }
    Ok(())
}
