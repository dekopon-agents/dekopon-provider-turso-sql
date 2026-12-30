// Not run in CI. A call costs a fixed amount (load, open, two pragmas, the closing checkpoint) and
// a little for each row, so the two are timed apart.

use std::sync::OnceLock;
#[path = "../tests/support/mod.rs"]
mod support;
use serde_json::json;
use support::Broker;

fn main() {
    divan::main();
}

// Divan times returned values, so returning an Err would record a failed sample.
fn fail(stage: &str, error: impl std::fmt::Display) -> ! {
    eprintln!("exec benchmark: {stage}: {error}");
    std::process::exit(1)
}

fn runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    RUNTIME.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap_or_else(|error| fail("multi-thread runtime", error))
    })
}

fn broker() -> Broker {
    runtime()
        .block_on(support::broker())
        .unwrap_or_else(|error| fail("broker setup", error))
}

fn run(broker: &Broker, statements: Vec<String>) {
    runtime()
        .block_on(broker.invoke("turso.exec", json!({"statements": statements})))
        .unwrap_or_else(|error| fail("running statements", error));
}

fn seeded(rows: usize) -> Broker {
    let broker = broker();
    let mut statements = vec!["CREATE TABLE note(id INTEGER PRIMARY KEY, body TEXT)".to_owned()];
    if rows > 0 {
        // One transaction: a commit for each statement would fill the log to the host's file limit
        // long before a thousand rows landed.
        statements.push("BEGIN".to_owned());
        statements.extend(inserts(rows));
        statements.push("COMMIT".to_owned());
    }
    run(&broker, statements);
    broker
}

fn inserts(rows: usize) -> Vec<String> {
    (0..rows)
        .map(|index| format!("INSERT INTO note(body) VALUES('row-{index}')"))
        .collect()
}

// Keep broker setup outside per-call timings because the registry loads only once per process and
// subsequent samples reuse it.
#[divan::bench(sample_count = 5, sample_size = 1)]
fn instantiate() -> Broker {
    broker()
}

#[divan::bench(sample_count = 20, sample_size = 1)]
fn exec_floor(bencher: divan::Bencher) {
    let broker = seeded(0);
    bencher.bench_local(|| run(&broker, vec!["SELECT 1".to_owned()]));
}

// We stop at 200 because each insert commits at least one 64 KiB page, and about 256 commits fill
// the log to the default 16 MiB file limit.
#[divan::bench(args = [1, 100, 200], sample_count = 10, sample_size = 1)]
fn insert_rows(bencher: divan::Bencher, rows: usize) {
    bencher
        .with_inputs(|| (seeded(0), inserts(rows)))
        .bench_values(|(broker, statements)| run(&broker, statements));
}

#[divan::bench(args = [100, 1000], sample_count = 10, sample_size = 1)]
fn insert_rows_in_one_transaction(bencher: divan::Bencher, rows: usize) {
    bencher
        .with_inputs(|| {
            let mut statements = vec!["BEGIN".to_owned()];
            statements.extend(inserts(rows));
            statements.push("COMMIT".to_owned());
            (seeded(0), statements)
        })
        .bench_values(|(broker, statements)| run(&broker, statements));
}

#[divan::bench(sample_count = 10, sample_size = 1)]
fn select_scan_1000(bencher: divan::Bencher) {
    let broker = seeded(1000);
    bencher.bench_local(|| {
        run(
            &broker,
            vec!["SELECT id, body FROM note ORDER BY id".to_owned()],
        );
    });
}

#[divan::bench(sample_count = 10, sample_size = 1)]
fn select_count_over_1000(bencher: divan::Bencher) {
    let broker = seeded(1000);
    bencher.bench_local(|| run(&broker, vec!["SELECT count(*) FROM note".to_owned()]));
}
