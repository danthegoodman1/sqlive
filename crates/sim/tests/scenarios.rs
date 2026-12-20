//! Scripted runs of situations a random seed reaches only by chance.

use sqlive::{Error, LiveDb, Options, ReadSetIndex};
use sqlive_sim::vfs::{FaultConfig, SimVfs};

fn options(vfs: &SimVfs) -> Options {
    Options::default().with_vfs(Some(vfs.name().to_owned()))
}

#[test]
fn indexed_windows_follow_rows_across_shared_endpoints() -> sqlive::Result<()> {
    let vfs = SimVfs::new(19, FaultConfig::none());
    let db = LiveDb::open_with("windows.db", options(&vfs))?;
    db.write(|tx| {
        tx.execute_batch(
            "CREATE TABLE events (ts INTEGER);
             INSERT INTO events VALUES (10), (15), (20), (25);",
        )
    })?;
    let queries = [
        "SELECT ts FROM events WHERE ts >= 10 AND ts < 20 ORDER BY ts",
        "SELECT ts FROM events WHERE ts < 30 AND ts >= 20 ORDER BY ts",
        "SELECT ts FROM events WHERE ts >= 10 AND ts <= 20 ORDER BY ts",
        "SELECT ts FROM events WHERE ts >= 10 ORDER BY ts LIMIT 2",
        "SELECT ts FROM events WHERE ts <= 20 ORDER BY ts DESC NULLS FIRST LIMIT 2",
    ];
    let query = |sql: &str| db.query(sql, (), |row| row.get::<_, i64>(0));
    let mut index = ReadSetIndex::new();
    let mut held = Vec::new();
    for (key, sql) in queries.iter().enumerate() {
        let result = query(sql)?;
        index.insert(key, result.read_set);
        held.push(result.rows);
    }
    let mut changes = db.changes();
    for write in [
        "UPDATE events SET ts = 20 WHERE ts = 15",
        "INSERT INTO events VALUES (10), (19), (30), (NULL)",
        "DELETE FROM events WHERE ts = 20",
        "UPDATE events SET ts = ts + 10",
    ] {
        db.write(|tx| tx.execute_batch(write))?;
        let event = changes.try_next().unwrap()?;
        let affected: Vec<_> = index.affected(&event).collect();
        for (key, sql) in queries.iter().enumerate() {
            let fresh = query(sql)?;
            let hit = affected.contains(&key);
            assert_eq!(hit, index.get(&key).unwrap().intersects(&event), "{sql}");
            if hit {
                index.insert(key, fresh.read_set);
                held[key] = fresh.rows;
            } else {
                assert_eq!(held[key], fresh.rows, "{sql} after {write}");
            }
        }
    }
    Ok(())
}

#[test]
fn a_commit_that_failed_to_sync_can_come_back_after_a_crash_and_streams_lag() {
    let mut faults = FaultConfig::none();
    // Every unsynced write reaches the media, so the failed commit's WAL
    // frames survive.
    faults.crash_keep_sector = 1.0;
    let vfs = SimVfs::new(7, faults);
    let db = LiveDb::open_with("scenario.db", options(&vfs)).unwrap();
    db.write(|tx| tx.execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY)"))
        .unwrap();
    let ((), before) = db
        .write(|tx| tx.execute_batch("INSERT INTO t VALUES (1)"))
        .unwrap();

    vfs.fail_next_sync();
    let failed = db.write(|tx| tx.execute_batch("INSERT INTO t VALUES (2)"));
    assert!(failed.is_err(), "the commit's WAL sync failed");
    assert_eq!(db.version(), before, "nothing was published");

    vfs.begin_crash();
    drop(db);
    vfs.finish_crash();
    let db = LiveDb::open_with("scenario.db", options(&vfs)).unwrap();
    assert_eq!(
        db.version(),
        before + 1,
        "the commit reached the WAL before its sync failed, so recovery keeps it"
    );
    let mut follower = db.changes_since(before).unwrap();
    assert!(
        matches!(follower.try_next(), Some(Err(Error::Lagged { .. }))),
        "a follower at the last published version must lag, since it never saw the recovered commit"
    );
    assert_eq!(count_rows(&vfs), 2);
}

#[test]
fn a_failed_vacuum_lags_every_stream_and_flags_the_next_write() {
    let vfs = SimVfs::new(8, FaultConfig::none());
    let db = LiveDb::open_with("scenario.db", options(&vfs)).unwrap();
    db.write(|tx| {
        tx.execute_batch(
            "CREATE TABLE t (a);
             INSERT INTO t VALUES (1), (2);
             DELETE FROM t WHERE a = 1;",
        )
    })
    .unwrap();
    let before = db.version();
    let mut follower = db.changes();

    vfs.fail_next_sync();
    assert!(db.vacuum().is_err(), "the vacuum's sync failed");
    assert_eq!(db.version(), before, "nothing was published");
    assert!(
        matches!(follower.try_next(), Some(Err(Error::Lagged { .. }))),
        "the vacuum may have renumbered rowids, so a follower must reload now"
    );

    let ((), version) = db
        .write(|tx| tx.execute_batch("INSERT INTO t VALUES (3)"))
        .unwrap();
    let event = db.changes_since(version - 1).unwrap().try_next().unwrap();
    assert!(
        event.unwrap().schema_changed,
        "the next write tells every consumer to reload"
    );
}

fn count_rows(vfs: &SimVfs) -> i64 {
    let conn = sqlive::rusqlite::Connection::open_with_flags_and_vfs(
        "scenario.db",
        sqlive::rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        vfs.name(),
    )
    .unwrap();
    conn.query_row("SELECT count(*) FROM t", [], |r| r.get(0))
        .unwrap()
}

#[test]
fn compound_subscriptions_follow_rows_between_rooms() -> sqlive::Result<()> {
    let vfs = SimVfs::new(23, FaultConfig::none());
    let db = LiveDb::open_with("rooms.db", options(&vfs).with_table_changes(2))?;
    db.write(|tx| {
        tx.execute_batch(
            "CREATE TABLE messages(tenant, room TEXT COLLATE NOCASE, author, body, seen);
         INSERT INTO messages VALUES(1, 'first', 7, 'hello', 0), (2, 'second', 7, 'bye', 1);",
        )
    })?;
    let query = |key: usize| {
        let room = ["FIRST", "second"][key % 2];
        let tenant = (key / 2 % 2 + 1) as i64;
        db.query(
            "SELECT body FROM messages WHERE tenant=@tenant AND room=:room AND author=7 ORDER BY rowid",
            sqlive::rusqlite::named_params!{"room":room, "tenant":tenant},
            |row| row.get::<_,String>(0),
        )
    };
    let mut index = ReadSetIndex::new();
    let mut held = Vec::new();
    for key in 0..160 {
        let result = query(key)?;
        index.insert(key, result.read_set);
        held.push(result.rows);
    }
    let mut changes = db.changes();
    for write in [
        "UPDATE messages SET seen=2",
        "UPDATE messages SET room='SECOND' WHERE tenant=1",
        "UPDATE messages SET tenant=2, body='moved' WHERE tenant=1",
        "INSERT INTO messages VALUES(2, 'first', 7, 'again', 0)",
        "UPDATE messages SET body='all'",
        "DELETE FROM messages WHERE room='first'",
    ] {
        db.write(|tx| tx.execute_batch(write))?;
        let event = changes.try_next().expect("committed")?;
        let affected = index.affected(&event).collect::<Vec<_>>();
        for (key, rows) in held.iter_mut().enumerate() {
            let fresh = query(key)?;
            let hit = affected.binary_search(&key).is_ok();
            assert_eq!(hit, index.get(&key).unwrap().intersects(&event));
            if hit {
                *rows = fresh.rows;
                index.insert(key, fresh.read_set);
            } else {
                assert_eq!(*rows, fresh.rows, "missed key {key} after {write}");
            }
        }
    }
    Ok(())
}
