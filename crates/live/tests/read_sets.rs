//! Read sets saved independently of their database and restored for later commits.

mod common;

use common::open;
use sqlive::{Condition, Error, LiveDb, ReadSet, ReadSetIndex, Value};

fn round_trip(set: &ReadSet) -> ReadSet {
    let bytes = set.to_bytes();
    let restored = ReadSet::from_bytes(&bytes).unwrap();
    assert_eq!(&restored, set);
    assert_eq!(restored.to_bytes(), bytes);
    let mut index = ReadSetIndex::new();
    index.insert(1, restored.clone());
    index.insert(2, set.clone());
    assert_eq!(index.get_owned(&1).unwrap().to_bytes(), bytes);
    assert_eq!(index.get(&1).unwrap().to_bytes(), bytes);
    assert_eq!(index.remove(&1).unwrap().to_bytes(), bytes);
    assert_eq!(index.remove(&2).unwrap().to_bytes(), bytes);
    assert!(!index.contains_key(&1));
    restored
}

#[test]
fn preserves_tables_filters_and_window_boundaries() {
    let db = open(
        "read-sets",
        "CREATE TABLE Items (id INTEGER PRIMARY KEY, k, name TEXT COLLATE RTRIM);
         CREATE TABLE tags (k);
         INSERT INTO Items VALUES (1, NULL, 'a'), (2, 9, 'b');
         CREATE VIRTUAL TABLE docs USING fts5(body);",
    );
    for sql in [
        "SELECT 1",
        "SELECT * FROM Items",
        "SELECT version FROM _sqlive_meta",
        "SELECT rowid FROM docs WHERE docs MATCH 'hello'",
        "SELECT * FROM Items JOIN tags USING (k)",
        "SELECT * FROM Items a, Items b WHERE a.id = 3 AND b.k IS 2",
        "SELECT * FROM Items WHERE k IS NULL AND name IS NOT NULL",
        "SELECT * FROM Items WHERE k BETWEEN -1 AND 3 AND name > 'A '",
        "SELECT * FROM Items WHERE k <= 4 AND name COLLATE NOCASE = 'b'",
        "SELECT * FROM Items WHERE k = NULL",
        "SELECT * FROM Items ORDER BY k DESC NULLS FIRST LIMIT 1",
        "SELECT * FROM Items ORDER BY name ASC NULLS LAST LIMIT 1",
    ] {
        let set = db.query(sql, (), |_| Ok(())).expect(sql).read_set;
        round_trip(&set);
    }
}

#[test]
fn bound_values_keep_their_storage_class_and_bits() {
    let db = open("read-set-values", "CREATE TABLE t(x)");
    let params = vec![
        Value::Integer(i64::MIN),
        Value::Integer(i64::MAX),
        Value::Real(-0.0),
        Value::Real(f64::INFINITY),
        Value::Text("é\0☃".into()),
        Value::Blob(vec![0xff; 254]),
        Value::Blob(vec![0; 255]),
    ];
    let result = db
        .query(
            "SELECT x FROM t WHERE x IN (?,?,?,?,?,?,?)",
            &params,
            |_| Ok(()),
        )
        .unwrap();
    let restored = round_trip(&result.read_set);
    let table = restored.tables().next().unwrap();
    let terms = &table.filter().conjunctions().unwrap()[0].constraints;
    let Condition::OneOf(values) = &terms[0].condition else {
        panic!("expected IN, got {terms:?}");
    };
    assert_eq!(&**values, &params);
    assert!(matches!(values[2], Value::Real(r) if r.is_sign_negative()));
}

#[test]
fn restored_index_follows_a_reopened_database_and_detects_a_gap() -> sqlive::Result<()> {
    let db = open(
        "read-set-resume",
        "CREATE TABLE t(x COLLATE NOCASE, y);
         INSERT INTO t VALUES('a', 7);",
    );
    let sql = "SELECT y FROM t WHERE x = ? ORDER BY y DESC LIMIT 1";
    let result = db.query(sql, ["A"], |row| row.get::<_, i64>(0))?;
    let bytes = result.read_set.to_bytes();
    // The last checked commit can be newer than the read set itself.
    let (_, checked) = db.write(|tx| tx.execute("INSERT INTO t VALUES('b', 10)", ()))?;
    assert!(!db.intersects_since(&result.read_set, checked)?);
    let path = db.path().to_owned();
    drop(db);

    let db = LiveDb::open(&path)?;
    let restored = ReadSet::from_bytes(&bytes)?;
    assert!(restored.version() < checked);
    let mut events = db.changes_since(checked)?;
    let mut index = ReadSetIndex::new();
    index.insert(1, restored.clone());
    for (x, y, hit) in [("a", 6, false), ("b", 10, false), ("a", 8, true)] {
        db.write(|tx| tx.execute("INSERT INTO t VALUES(?,?)", (x, y)))?;
        let event = events.try_next().unwrap()?;
        assert_eq!(restored.intersects(&event), hit);
        assert_eq!(index.affected(&event).next(), hit.then_some(1));
        let fresh = db.query(sql, ["A"], |row| row.get::<_, i64>(0))?;
        assert_eq!(fresh.rows != result.rows, hit);
        assert!(!round_trip(&fresh.read_set).intersects(&event));
    }
    drop(db);
    let db = LiveDb::open(&path)?;
    assert!(matches!(
        db.intersects_since(&restored, db.version()),
        Err(Error::Lagged { .. })
    ));
    Ok(())
}

#[test]
fn rejects_truncation_corruption_and_trailing_bytes() {
    let db = open("read-set-errors", "CREATE TABLE t(x)");
    let bytes = db
        .query("SELECT x FROM t WHERE x = 5", (), |_| Ok(()))
        .unwrap()
        .read_set
        .to_bytes();
    let invalid = |input: &[u8]| {
        assert!(matches!(
            ReadSet::from_bytes(input),
            Err(Error::InvalidReadSet)
        ));
    };
    for i in 0..bytes.len() {
        invalid(&bytes[..i]);
        let mut damaged = bytes.clone();
        damaged[i] ^= 1;
        invalid(&damaged);
    }
    invalid(&[bytes.as_slice(), &[0]].concat());
}
