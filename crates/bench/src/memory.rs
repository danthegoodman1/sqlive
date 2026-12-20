//! Memory: the Rust heap each chat subscription's read set takes in a
//! `ReadSetIndex`, the heap each event takes in the retained log, the heap
//! bulk transactions take while they run and leave in the log, and SQLite's
//! own heap.

use crate::{BODY, CHATS, QUERY, fill, fresh_dir, heap, peak, reset_peak, sqlite_heap};
use sqlive::{LiveDb, Options, ReadSet, ReadSetIndex};

const ROOMS: i64 = 10_000;
const SUBSCRIPTIONS: u32 = 100_000;
/// The default log capacity, so the log ends full.
const EVENTS: usize = 4_096;
/// Rows each bulk transaction writes.
const BULK: i64 = 200_000;

fn mebibytes(bytes: usize) -> f64 {
    bytes as f64 / (1024.0 * 1024.0)
}

/// A field of `/proc/self/status`, in kilobytes.
fn status_kb(field: &str) -> Option<usize> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    let line = status.lines().find(|line| line.starts_with(field))?;
    line.split_whitespace().nth(1)?.parse().ok()
}

/// One independently restored read set per user, with no shared query
/// metadata surviving the trip through the wire format.
pub fn restored() -> sqlive::Result<()> {
    const USERS: u32 = 1_000_000;
    const SQL: &str = "SELECT id, body FROM messages WHERE user_id = ?";
    let dir = fresh_dir("restored");
    let db = LiveDb::open(dir.join("bench.db").to_string_lossy())?;
    db.write(|tx| {
        tx.execute_batch(
            "CREATE TABLE messages(id INTEGER PRIMARY KEY, user_id INTEGER, body TEXT)",
        )
    })?;
    let snapshot = db.snapshot()?;
    let encoded = |id: u32| {
        snapshot
            .query(SQL, [i64::from(id)], |_| Ok(()))
            .map(|q| q.read_set.to_bytes())
    };
    let first = encoded(0)?;
    let rss = status_kb("VmRSS:");
    let before = heap();
    let mut index = ReadSetIndex::new();
    for id in 0..USERS {
        index.insert(id, ReadSet::from_bytes(&encoded(id)?)?);
    }
    let bytes = heap() - before;
    let resident = rss
        .zip(status_kb("VmRSS:"))
        .map(|(a, b)| b.saturating_sub(a) * 1024);
    assert_eq!(index.len(), USERS as usize);
    assert_eq!(index.get_owned(&0).unwrap().to_bytes(), first);
    drop(snapshot);
    let mut stream = db.changes();
    let selected = USERS / 2;
    db.write(|tx| tx.execute("INSERT INTO messages(user_id) VALUES (?)", [selected]))?;
    let event = stream.try_next().expect("insert committed")?;
    assert!(index.affected(&event).eq([selected]));
    println!(
        "{USERS} distinct restored queries, {bytes} bytes of Rust heap ({} bytes each)",
        bytes / USERS as usize
    );
    if let Some(bytes) = resident {
        println!("RSS grew by {bytes} bytes");
    }
    Ok(())
}

pub fn run() -> sqlive::Result<()> {
    let dir = fresh_dir("memory");
    let db = LiveDb::open(dir.join("bench.db").to_string_lossy())?;
    db.write(|tx| {
        tx.execute_batch(CHATS)?;
        fill(tx, ROOMS)
    })?;
    // Warm the reader's caches, so they count toward neither figure.
    db.query(QUERY, [0], |_| Ok(()))?;

    let before = heap();
    let mut held = Vec::with_capacity(SUBSCRIPTIONS as usize);
    for subscription in 0..SUBSCRIPTIONS {
        let room = i64::from(subscription) % ROOMS;
        held.push(db.query(QUERY, [room], |_| Ok(()))?.read_set);
    }
    let read_set_bytes = heap() - before;
    drop(held);

    let before = heap();
    let mut index = ReadSetIndex::new();
    for subscription in 0..SUBSCRIPTIONS {
        let room = i64::from(subscription) % ROOMS;
        let result = db.query(QUERY, [room], |_| Ok(()))?;
        index.insert(subscription, result.read_set);
    }
    let index_bytes = heap() - before;

    let before = heap();
    for i in 0..EVENTS {
        db.write(|tx| {
            tx.execute(
                "INSERT INTO chats (room, created_at, body) VALUES (?1, ?2, ?3)",
                (i as i64 % ROOMS, 100 + i as i64, BODY),
            )
        })?;
    }
    let log_bytes = heap() - before;

    println!("\n## memory\n");
    println!("| Held | Count | Rust heap | Per item |");
    println!("| --- | ---: | ---: | ---: |");
    println!(
        "| Chat-query read sets, held alone | {SUBSCRIPTIONS} | {:.1} MiB | {} bytes |",
        mebibytes(read_set_bytes),
        read_set_bytes / SUBSCRIPTIONS as usize
    );
    println!(
        "| Chat-query read sets in a `ReadSetIndex` | {SUBSCRIPTIONS} | {:.1} MiB | {} bytes |",
        mebibytes(index_bytes),
        index_bytes / SUBSCRIPTIONS as usize
    );
    println!(
        "| Retained events, each inserting one chat | {EVENTS} | {:.1} MiB | {} bytes |",
        mebibytes(log_bytes),
        log_bytes / EVENTS
    );
    println!(
        "\nSQLite's heap: {:.1} MiB. Process RSS: {:.0} MiB (peak {:.0} MiB).",
        mebibytes(sqlite_heap() as usize),
        status_kb("VmRSS:").unwrap_or(0) as f64 / 1024.0,
        status_kb("VmHWM:").unwrap_or(0) as f64 / 1024.0
    );
    drop(index);
    drop(db);

    println!(
        "\n| One {BULK}-row insert, then three updates of every row | Peak Rust heap | Left in the log |"
    );
    println!("| --- | ---: | ---: |");
    let unbounded = Options::default()
        .with_log_bytes(usize::MAX)
        .with_table_changes(usize::MAX);
    let listed = Options::default().with_table_changes(usize::MAX);
    for (label, options) in [
        ("Default options", Options::default()),
        ("Every row listed (`table_changes: usize::MAX`)", listed),
        ("Every row listed, and no log budget", unbounded),
    ] {
        let (peak, left) = bulk(options)?;
        println!(
            "| {label} | {:.1} MiB | {:.1} MiB |",
            mebibytes(peak),
            mebibytes(left)
        );
    }
    Ok(())
}

/// The most Rust heap four bulk transactions hold while they run, and what
/// they leave in the log.
fn bulk(options: Options) -> sqlive::Result<(usize, usize)> {
    let dir = fresh_dir("memory-bulk");
    let db = LiveDb::open_with(dir.join("bench.db").to_string_lossy(), options)?;
    db.write(|tx| tx.execute_batch(CHATS))?;
    let before = heap();
    reset_peak();
    db.write(|tx| {
        let mut insert =
            tx.prepare("INSERT INTO chats (room, created_at, body) VALUES (?1, ?2, ?3)")?;
        for i in 0..BULK {
            insert.execute((i % ROOMS, i, BODY))?;
        }
        Ok(())
    })?;
    for _ in 0..3 {
        db.write(|tx| tx.execute("UPDATE chats SET created_at = created_at + 1", []))?;
    }
    Ok((peak() - before, heap() - before))
}
