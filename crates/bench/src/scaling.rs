//! Costs that grow with the number of subscriptions, columns, bindings,
//! tables and retained events. Measure lookup separately from SQLite I/O.

use crate::fresh_dir;
use sqlive::{LiveDb, Options, ParamValues, ReadSetIndex, Result, Value};
use std::hint::black_box;
use std::time::Instant;

fn measure<T>(name: &str, runs: usize, mut run: impl FnMut(usize) -> Result<T>) -> Result<()> {
    black_box(run(0)?);
    let start = Instant::now();
    for i in 1..=runs {
        black_box(run(i)?);
    }
    let us = start.elapsed().as_secs_f64() * 1e6 / runs as f64;
    println!("| {name} | {runs} | {us:.3} |");
    Ok(())
}

pub fn run() -> Result<()> {
    let dir = fresh_dir("scaling");
    println!("\n## Scaling\n");
    println!("| Workload | Runs | µs per run |");
    println!("| --- | ---: | ---: |");
    let db = LiveDb::open(dir.join("rooms.db").to_string_lossy())?;
    db.write(|tx| {
        tx.execute_batch(
            "CREATE TABLE m(tenant INTEGER, room INTEGER, body TEXT, seen INTEGER);
             CREATE INDEX rooms ON m(tenant,room);",
        )
    })?;
    subscriptions(&db)?;
    let db = LiveDb::open_with(
        dir.join("schema.db").to_string_lossy(),
        Options::default().with_readers(0),
    )?;
    queries(&db)
}

fn subscriptions(db: &LiveDb) -> Result<()> {
    // Keep the original snapshot so every read set predates the events.
    let snapshot = db.snapshot()?;
    let mut stream = db.changes();
    let mut inserts = Vec::new();
    for i in 0..128 {
        db.write(|tx| {
            tx.execute(
                "INSERT INTO m VALUES(42,?1,'text',0)",
                [(i * 7919) % 10_000],
            )
        })?;
        inserts.push(stream.try_next().expect("insert")?);
    }
    db.write(|tx| {
        tx.execute_batch(
            "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<972)
             INSERT INTO m SELECT 42, i, 'text', 0 FROM n;",
        )
    })?;
    let batch = stream.try_next().expect("batch")?;
    db.write(|tx| tx.execute("UPDATE m SET seen=1", ()))?;
    let unseen = stream.try_next().expect("update")?;
    assert_eq!(unseen.changes.len(), 1100);

    for (case, sql) in [
        (
            "Tenant first",
            "SELECT body FROM m WHERE tenant=?1 AND room=?2",
        ),
        (
            "Room first",
            "SELECT body FROM m WHERE room=?2 AND tenant=?1",
        ),
    ] {
        let mut index = ReadSetIndex::new();
        let build = Instant::now();
        for id in 0..100_000 {
            index.insert(
                id,
                snapshot.query(sql, [42, id % 10_000], |_| Ok(()))?.read_set,
            );
        }
        println!(
            "| {case}, build per subscription | 100000 | {:.3} |",
            build.elapsed().as_micros() as f64 / 100_000.0
        );
        for (i, event) in inserts.iter().enumerate() {
            let room = (i as i64 * 7919) % 10_000;
            assert!(index.affected(event).eq((0..10).map(|k| room + k * 10_000)));
        }
        measure(&format!("{case}, match 10 of 100,000"), 1024, |i| {
            Ok(index.affected(&inserts[i % inserts.len()]).count())
        })?;
    }

    let read = snapshot
        .query("SELECT room,body FROM m WHERE tenant=?1", [42], |_| Ok(()))?
        .read_set;
    let mut index = ReadSetIndex::new();
    for id in 0..10_000 {
        index.insert(id, read.clone());
    }
    // Include a different projection under a key these writes never reach.
    index.insert(
        10_000,
        snapshot
            .query("SELECT seen FROM m WHERE tenant=43", (), |_| Ok(()))?
            .read_set,
    );
    assert!(index.affected(&batch).eq(0..10_000));
    measure("972 inserts, 10,000 subscribers", 32, |_| {
        Ok(index.affected(&batch).count())
    })?;
    measure(
        "1,100 updates to an unwatched column, 10,000 subscribers",
        3,
        |_| {
            assert_eq!(index.affected(&unseen).count(), 0);
            Ok(())
        },
    )?;
    let first = snapshot
        .query("SELECT body FROM m WHERE room=0", (), |_| Ok(()))?
        .read_set;
    let miss = snapshot
        .query("SELECT body FROM m WHERE room=-1", (), |_| Ok(()))?
        .read_set;
    let through = db.version();
    for (label, rs, expected) in [("early hit", &first, true), ("miss", &miss, false)] {
        measure(&format!("Log {label}, 130 commits"), 10_000, |_| {
            assert_eq!(db.intersects_since(rs, through)?, expected);
            Ok(())
        })?;
    }
    // A changed column follows a large, unchanged one in the projection.
    let read = snapshot
        .query("SELECT body, seen FROM m WHERE tenant=42", (), |_| Ok(()))?
        .read_set;
    let mut index = ReadSetIndex::new();
    for id in 0..10_000 {
        index.insert(id, read.clone());
    }
    db.write(|tx| tx.execute("UPDATE m SET body=?1 WHERE rowid=1", ["x".repeat(65536)]))?;
    stream.try_next().expect("body")?;
    db.write(|tx| tx.execute("UPDATE m SET seen=2 WHERE rowid=1", ()))?;
    let visible = stream.try_next().expect("visible update")?;
    assert!(index.affected(&visible).eq(0..10_000));
    measure(
        "Visible update beside 64 KiB of unchanged text, 10,000 subscribers",
        16,
        |_| Ok(index.affected(&visible).count()),
    )?;
    Ok(())
}

fn queries(db: &LiveDb) -> Result<()> {
    let columns = (0..512)
        .rev()
        .map(|i| format!("c{i:04}"))
        .collect::<Vec<_>>()
        .join(",");
    let tables = (0..500)
        .map(|i| format!("CREATE TABLE t{i}(x);"))
        .collect::<String>();
    db.write(|tx| {
        tx.execute_batch(&format!(
            "{tables} CREATE TABLE wide({columns},extra); INSERT INTO wide DEFAULT VALUES;"
        ))
    })?;
    let snapshot = db.snapshot()?;
    let wide = snapshot
        .query(&format!("SELECT {columns} FROM wide"), (), |_| Ok(()))?
        .read_set;
    let mut stream = db.changes();
    db.write(|tx| tx.execute("UPDATE wide SET extra=1", ()))?;
    let update = stream.try_next().expect("update")?;
    measure("Unwatched update, 512 projected columns", 500, |_| {
        assert!(!wide.intersects(&update));
        Ok(())
    })?;
    measure("Distinct SQL texts, 500 tables", 2000, |i| {
        snapshot.query(&format!("SELECT x FROM t0 WHERE x={i}"), (), |_| Ok(()))
    })?;
    measure("New reader, 500 tables", 200, |_| {
        db.query("SELECT x FROM t0", (), |_| Ok(()))
    })?;
    for count in [1, 500, 2000] {
        let names = (0..count)
            .map(|i| format!(":x{i}"))
            .collect::<Vec<_>>()
            .join(",");
        let sql = format!("SELECT x FROM t0 WHERE x IN ({names})");
        let params = ParamValues::Named(
            (0..count)
                .map(|i| (format!("x{i}"), Value::Integer(i)))
                .collect(),
        );
        measure(
            &format!(
                "Cached query, {count} named parameter{}",
                if count == 1 { "" } else { "s" }
            ),
            (100_000 / count) as usize,
            |_| snapshot.query(&sql, &params, |_| Ok(())),
        )?;
    }
    Ok(())
}
