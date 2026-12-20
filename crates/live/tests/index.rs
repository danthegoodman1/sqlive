//! `ReadSetIndex` against brute force: for random read sets and events,
//! `affected` returns exactly the keys whose read set intersects the event.

mod common;

use sqlive::rusqlite::params_from_iter;
use sqlive::rusqlite::types::Value;
use sqlive::{CommitEvent, LiveDb, ReadSet, ReadSetIndex};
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
    let filter = match rng.below(12) {
        0..=2 => format!("{column} = {}", param(rng)),
        3 => format!("{column} IN ({}, {})", param(rng), param(rng)),
        4 => format!("{column} > {}", param(rng)),
        5 => format!("{column} <= {}", param(rng)),
        6 => format!("{column} BETWEEN {} AND {}", param(rng), param(rng)),
        7 => format!("{column} IS NULL"),
        8 => format!("{column} = {} COLLATE NOCASE", param(rng)),
        9 => format!("{column} = {} OR {column} IS NULL", param(rng)),
        10 => format!("{column} IS NOT NULL AND a = {}", param(rng)),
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
    let mut brute: BTreeMap<u32, ReadSet> = BTreeMap::new();
    let (mut events, mut hits, mut batches, mut already_seen) = (0, 0, 0, 0);
    let mut earlier: Option<CommitEvent> = None;
    for step in 0..2000 {
        match rng.below(10) {
            // Subscribe, or re-run a subscription and replace its read set.
            0..=3 => {
                let key = rng.below(60) as u32;
                let (sql, params) = query(&mut rng);
                let read_set = db.query(&sql, params, |_| Ok(())).unwrap().read_set;
                index.insert(key, read_set.clone());
                brute.insert(key, read_set);
            }
            4 => {
                let key = rng.below(60) as u32;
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
                events += 1;
                hits += found.len();
                batches += usize::from(event.changes.len() > 1);
                // An event some read sets already reflect affects only the
                // older ones.
                if let Some(earlier) = &earlier {
                    let expected = intersecting(earlier);
                    let found: Vec<u32> = index.affected(earlier).collect();
                    assert_eq!(found, expected, "step {step}: {earlier:?}");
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
