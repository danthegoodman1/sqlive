//! Follow disjoint time windows. Alternate between commits where each row
//! hits a distinct window and commits entirely beyond the newest window.

use crate::fresh_dir;
use sqlive::{LiveDb, ReadSetIndex};
use std::time::{Duration, Instant};

const ROWS_PER_CASE: usize = 200;

pub fn run() -> sqlive::Result<()> {
    let dir = fresh_dir("ranges");
    println!(
        "\n## ranges: {} rows per run in {}\n",
        ROWS_PER_CASE * 2,
        dir.display()
    );
    println!(
        "| Predicate | Windows | Rows/commit | Build ms | Match hits µs | Match misses µs | Write, match and rerun µs/commit |"
    );
    println!("| --- | ---: | ---: | ---: | ---: | ---: | ---: |");
    // The two predicates cover the same integer timestamps.
    for (predicate, offset) in [("ts >= ?1 AND ts < ?2", 10), ("ts BETWEEN ?1 AND ?2", 9)] {
        let sql = format!("SELECT id, ts, body FROM events WHERE {predicate}");
        let bounds = |key: usize| {
            let low = key as i64 * 10;
            [low, low + offset]
        };
        for (windows, batch) in [(1_000, 1), (10_000, 1), (100_000, 1), (100_000, 20)] {
            let path = dir.join(format!("events-{offset}-{windows}-{batch}.db"));
            let db = LiveDb::open(path.to_string_lossy())?;
            db.write(|tx| {
                tx.execute_batch(
                    "CREATE TABLE events (id INTEGER PRIMARY KEY, ts INTEGER, body TEXT);
                     CREATE INDEX events_ts ON events (ts);",
                )
            })?;
            let mut index = ReadSetIndex::new();
            let mut hashes = Vec::with_capacity(windows);
            let started = Instant::now();
            for key in 0..windows {
                let result = db.query(&sql, bounds(key), |_| Ok(()))?;
                index.insert(key, result.read_set);
                hashes.push(result.hash);
            }
            let built = started.elapsed();

            // Spread hits across the tree. Sort each batch into the key
            // order that affected() must return, outside the timed loop.
            let mut inside: Vec<_> = (0..ROWS_PER_CASE).map(|i| i * 7919 % windows).collect();
            for keys in inside.chunks_mut(batch) {
                keys.sort_unstable();
            }
            let outside: Vec<_> = (windows..windows + ROWS_PER_CASE).collect();
            let mut changes = db.changes();
            let (mut hit, mut miss) = (Duration::ZERO, Duration::ZERO);
            let started = Instant::now();
            for (hits, misses) in inside.chunks(batch).zip(outside.chunks(batch)) {
                for (rows, expected, elapsed) in
                    [(hits, hits, &mut hit), (misses, &[][..], &mut miss)]
                {
                    db.write(|tx| {
                        let mut insert =
                            tx.prepare("INSERT INTO events (ts, body) VALUES (?1, 'row')")?;
                        for &key in rows {
                            insert.execute([key as i64 * 10 + 5])?;
                        }
                        Ok(())
                    })?;
                    let event = changes.try_next().expect("committed")?;
                    let lookup = Instant::now();
                    let keys: Vec<_> = index.affected(&event).collect();
                    *elapsed += lookup.elapsed();
                    assert_eq!(keys, expected);
                    for key in keys {
                        let fresh =
                            db.rerun(&sql, bounds(key), hashes[key], |r| r.get::<_, String>(2))?;
                        assert!(!fresh.unchanged);
                        hashes[key] = fresh.hash;
                        index.insert(key, fresh.read_set);
                    }
                }
            }
            let total = started.elapsed();
            let micros =
                |time: Duration| time.as_secs_f64() * 1e6 / ROWS_PER_CASE.div_ceil(batch) as f64;
            println!(
                "| `{predicate}` | {windows} | {batch} | {:.1} | {:.2} | {:.2} | {:.2} |",
                built.as_secs_f64() * 1e3,
                micros(hit),
                micros(miss),
                micros(total) / 2.0
            );
        }
    }
    Ok(())
}
