// A transient write-lock wait must be retried, not surfaced as
// `database is locked` (SQLITE_BUSY). Before this test the store waited at most
// 5 s once, then returned the lock error to the caller.
use fungos_records::Store;
use std::time::{Duration, Instant};

fn put(store: &mut Store, entity: &str) {
    store
        .append(
            "test/book",
            entity,
            "record.put",
            serde_json::json!({
                "schema_id": "test/thing",
                "schema_version": 1,
                "fields": { "entity": entity }
            }),
        )
        .expect("append must wait out a transient writer, not return 'database is locked'");
}

#[test]
fn a_long_writer_is_waited_out_within_the_retry_deadline() {
    // Short per-statement wait so the test exercises the retry loop, not just
    // the sqlite busy handler. The deadline is long enough to outlast the
    // holder but short enough to keep the suite fast.
    unsafe {
        std::env::set_var("FUNGOS_RECORDS_BUSY_TIMEOUT_MS", "200");
        std::env::set_var("FUNGOS_RECORDS_RETRY_DEADLINE_MS", "15000");
    }

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("store");
    let device = dir.path().join("device");

    let holder = Store::open(&root, &device).unwrap();
    let writer = Store::open(&root, &device).unwrap();

    let hold = std::thread::spawn(move || {
        holder.db.execute_batch("BEGIN IMMEDIATE").unwrap();
        std::thread::sleep(Duration::from_millis(5500));
        holder.db.execute_batch("COMMIT").unwrap();
    });

    std::thread::sleep(Duration::from_millis(150));
    let mut writer = writer;
    let started = Instant::now();
    put(&mut writer, "e1");
    let waited = started.elapsed();
    hold.join().unwrap();

    assert!(
        waited >= Duration::from_millis(5000),
        "append returned too fast to have waited for the writer: {waited:?}"
    );
    let count: i64 = writer
        .db
        .query_row("SELECT COUNT(*) FROM records WHERE book_id='test/book'", [], |row| row.get(0))
        .unwrap();
    assert_eq!(count, 1, "the retried write committed exactly once");
}

#[test]
fn concurrent_writers_do_not_collide_on_sequence() {
    unsafe {
        std::env::set_var("FUNGOS_RECORDS_BUSY_TIMEOUT_MS", "200");
        std::env::set_var("FUNGOS_RECORDS_RETRY_DEADLINE_MS", "15000");
    }
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("store");
    let device = dir.path().join("device");
    let handles: Vec<_> = (0..6)
        .map(|n| {
            let root = root.clone();
            let device = device.clone();
            std::thread::spawn(move || {
                let mut store = Store::open(&root, &device).unwrap();
                for i in 0..5 {
                    put(&mut store, &format!("e-{n}-{i}"));
                }
            })
        })
        .collect();
    for handle in handles {
        handle.join().expect("writer thread");
    }
    let store = Store::open(&root, &device).unwrap();
    let records: i64 = store
        .db
        .query_row("SELECT COUNT(*) FROM records WHERE book_id='test/book'", [], |row| row.get(0))
        .unwrap();
    let ops: i64 = store
        .db
        .query_row("SELECT COUNT(*) FROM ops WHERE book_id='test/book'", [], |row| row.get(0))
        .unwrap();
    assert_eq!(records, 30, "every write materialized");
    assert_eq!(ops, 30, "no lost or duplicated ops");
}
