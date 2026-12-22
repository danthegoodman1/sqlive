//! How commits reach the drive. This binary defines `fsync` and `fdatasync`
//! itself, so SQLite links to them and each test counts the calls its thread
//! makes. Counting is all they do: these tests need no durable files.
#![cfg(target_os = "linux")]

mod common;

use std::cell::Cell;
use std::ffi::c_int;

thread_local! {
    static FSYNCS: Cell<usize> = const { Cell::new(0) };
    static FDATASYNCS: Cell<usize> = const { Cell::new(0) };
}

#[unsafe(no_mangle)]
extern "C" fn fsync(_: c_int) -> c_int {
    FSYNCS.set(FSYNCS.get() + 1);
    0
}

#[unsafe(no_mangle)]
extern "C" fn fdatasync(_: c_int) -> c_int {
    FDATASYNCS.set(FDATASYNCS.get() + 1);
    0
}

#[test]
fn each_commit_syncs_the_wal_once() -> sqlive::Result<()> {
    let db = common::open("syncs", "CREATE TABLE t (id INTEGER PRIMARY KEY, v)");
    for v in 0..10 {
        FSYNCS.set(0);
        FDATASYNCS.set(0);
        db.write(|tx| tx.execute("INSERT INTO t (v) VALUES (?1)", [v]).map(|_| ()))?;
        // Which call SQLite makes depends on the build's `LIBSQLITE3_FLAGS`; the
        // Node tests check the addon's.
        assert_eq!(FSYNCS.get() + FDATASYNCS.get(), 1, "commit {v}");
    }
    Ok(())
}
