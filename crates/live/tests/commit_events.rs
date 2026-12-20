//! Commit events crossing a process boundary together with saved read sets.

mod common;

use common::{open, temp_db};
use sqlive::{CommitEvent, Error, LiveDb, Op, Options, ReadSet, ReadSetIndex, Value};

fn round_trip(events: &mut sqlive::Changes) -> CommitEvent {
    let event = events.try_next().unwrap().unwrap();
    let bytes = event.to_bytes();
    let restored = CommitEvent::from_bytes(&bytes).unwrap();
    assert_eq!(restored, *event);
    assert_eq!(restored.to_bytes(), bytes);
    restored
}

#[test]
fn preserves_interleaved_rows_and_both_sides_of_an_update() -> sqlive::Result<()> {
    let db = open(
        "remote-rows",
        "CREATE TABLE Items (id INTEGER PRIMARY KEY, room, body, weight, extra);
         CREATE TABLE tags (k TEXT PRIMARY KEY, v) WITHOUT ROWID;
         INSERT INTO Items VALUES (-1, 7, NULL, 1.5, x'ff'), (2, 8, 'bye', 0, NULL);",
    );
    let sql = "SELECT body FROM Items WHERE room = ?";
    let mut index = ReadSetIndex::new();
    for room in [7, 8, 9] {
        let result = db.query(sql, [room], |_| Ok(()))?;
        index.insert(room, ReadSet::from_bytes(&result.read_set.to_bytes())?);
    }
    let mut events = db.changes();
    db.write(|tx| {
        tx.execute_batch(
            "UPDATE Items SET room = 8, body = 'é' || char(0), extra = zeroblob(255) WHERE id = -1;
             INSERT INTO tags VALUES ('key', -9223372036854775808);
             DELETE FROM Items WHERE id = 2;
             INSERT INTO Items VALUES (9223372036854775807, 8, 'new', 1e999, NULL);",
        )
    })?;
    let event = round_trip(&mut events);
    drop(db);
    assert_eq!(index.affected(&event).collect::<Vec<_>>(), [7, 8]);
    let changes = &event.changes;
    assert_eq!(changes[0].op, Op::Update);
    assert_eq!(changes[0].rowid, Some(-1));
    let row = changes[0].new.as_ref().unwrap();
    assert_eq!(row.get("BODY"), Some(&Value::Text("é\0".into())));
    assert_eq!(changes[1].rowid, None);
    assert_eq!(changes[2].op, Op::Delete);
    assert_eq!(changes[3].rowid, Some(i64::MAX));
    Ok(())
}

#[test]
fn preserves_schema_changes_whole_tables_and_empty_commits() -> sqlive::Result<()> {
    let db = LiveDb::open_with(
        temp_db("remote-cap"),
        Options::default().with_table_changes(1),
    )?;
    let mut events = db.changes();
    db.write(|tx| tx.execute_batch("CREATE TABLE a(x); CREATE TABLE b(y);"))?;
    assert!(round_trip(&mut events).schema_changed);
    let set = db
        .query("SELECT x FROM a WHERE x = 99", (), |_| Ok(()))?
        .read_set;
    db.write(|tx| tx.execute_batch("INSERT INTO a VALUES(1),(2); INSERT INTO b VALUES(3);"))?;
    let event = round_trip(&mut events);
    assert_eq!(event.whole_tables, ["a"]);
    assert_eq!(event.changes.len(), 1);
    assert!(set.intersects(&event));
    db.write(|_| Ok(()))?;
    let empty = round_trip(&mut events);
    assert_eq!(empty.version, event.version + 1);
    assert!(!set.intersects(&empty));
    Ok(())
}

#[test]
fn rejects_damage_and_does_not_confuse_events_with_read_sets() -> sqlive::Result<()> {
    let db = open("remote-errors", "CREATE TABLE t(k)");
    let mut events = db.changes();
    let read_set = db.query("SELECT k FROM t", (), |_| Ok(()))?.read_set;
    db.write(|tx| tx.execute("INSERT INTO t VALUES(42)", ()))?;
    let bytes = events.try_next().unwrap()?.to_bytes();
    let invalid = |data: &[u8]| {
        assert!(matches!(
            CommitEvent::from_bytes(data),
            Err(Error::InvalidCommitEvent)
        ));
    };
    for i in 0..bytes.len() {
        invalid(&bytes[..i]);
        let mut damaged = bytes.clone();
        damaged[i] ^= 1;
        invalid(&damaged);
    }
    invalid(&read_set.to_bytes());
    invalid(&[bytes.as_slice(), &[0]].concat());
    assert!(matches!(
        ReadSet::from_bytes(&bytes),
        Err(Error::InvalidReadSet)
    ));
    Ok(())
}
