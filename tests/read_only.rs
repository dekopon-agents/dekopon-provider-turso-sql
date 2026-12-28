//! `with_database_read_only`, driven through the real broker under a read-only storage grant.
//!
//! The capabilities live in `tests/component`, which this suite builds itself: the shipped
//! provider only ever writes. Its writer and reader share one durable store per test.

mod support;

use dekopon_broker_host::BrokerHostError;
use serde_json::{Value, json};
use std::{path::PathBuf, process::Command};
use support::{Broker, Files, TestError, broker_for};

const REFUSED: &str = "the database is open for reading only";

fn build() -> Result<PathBuf, TestError> {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let target = root.join("target");
    let flags = std::fs::read_to_string(root.join("rustflags"))?;
    let status = Command::new(env!("CARGO"))
        .current_dir(&root)
        // The encoded form outranks any RUSTFLAGS the suite itself was started with.
        .env(
            "CARGO_ENCODED_RUSTFLAGS",
            flags.split_whitespace().collect::<Vec<_>>().join("\x1f"),
        )
        .args(["build", "--locked", "--release"])
        .args(["--package", "turso-sql-io-test-component"])
        .args(["--target", "wasm32-unknown-unknown", "--target-dir"])
        .arg(&target)
        .status()
        .map_err(|error| TestError::Host(format!("starting cargo: {error}")))?;
    if !status.success() {
        return Err(TestError::Host(format!(
            "cargo failed to build test component: {status}"
        )));
    }
    let component = target.join("turso-sql-io-test-component.wasm");
    let status = Command::new("wasm-tools")
        .args(["component", "new"])
        .arg(target.join("wasm32-unknown-unknown/release/turso_sql_io_test_component.wasm"))
        .arg("-o")
        .arg(&component)
        .status()
        .map_err(|error| TestError::Host(format!("starting wasm-tools: {error}")))?;
    if !status.success() {
        return Err(TestError::Host(format!(
            "wasm-tools failed to encode test component: {status}"
        )));
    }
    Ok(component)
}

async fn write(broker: &Broker, statements: &[&str]) -> Result<(), TestError> {
    broker
        .invoke("fixture.write", json!({ "statements": statements }))
        .await?;
    Ok(())
}

/// Commits `statements`, then traps before `with_database` reaches its checkpoint.
async fn write_cut_off(broker: &Broker, statements: &[&str]) -> Result<(), TestError> {
    let input = json!({ "statements": statements, "cut_off": true });
    let error = broker
        .invoke("fixture.write", input)
        .await
        .err()
        .ok_or_else(|| TestError::Host("expected the writer to trap".into()))?;
    let Some(BrokerHostError::Invoke { capability, .. }) = error.invocation_error() else {
        return Err(error);
    };
    assert_eq!(capability.as_str(), "fixture.write");
    assert_eq!(error.provider_failure(), None, "a trap, not SQL: {error}");
    Ok(())
}

/// Runs `statements` read-only and checks, by the adapter's counters, the host's evidence and
/// the stored bytes, that nothing was changed.
async fn read(broker: &Broker, statements: &[&str]) -> Result<Value, TestError> {
    let before = broker.stored_files()?;
    let (output, evidence) = broker
        .invoke_read_only("fixture.read", json!({ "statements": statements }))
        .await?;
    assert_eq!(
        output["changes"],
        json!({"write": 0, "truncate": 0, "remove": 0, "sync": 0})
    );
    assert_eq!((evidence.write_bytes, evidence.syncs), (0, 0));
    assert!(broker.stored_files()? == before, "a stored file changed");
    Ok(output["results"].clone())
}

/// Whether a write-ahead log with frames in it is on disk, by its magic number.
fn has_log(files: &Files) -> bool {
    files
        .values()
        .any(|bytes| bytes.starts_with(&[0x37, 0x7f, 0x06]))
}

#[tokio::test(flavor = "multi_thread")]
async fn a_properly_closed_database_is_read() -> Result<(), TestError> {
    let broker = broker_for(build).await?;
    write(
        &broker,
        &[
            "CREATE TABLE note(body TEXT)",
            "INSERT INTO note VALUES('kept')",
        ],
    )
    .await?;

    let results = read(&broker, &["SELECT body FROM note"]).await?;
    assert_eq!(results, json!([{"rows": [["kept"]]}]));
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn rows_a_cut_off_writer_left_in_the_log_are_read_and_the_log_stays() -> Result<(), TestError>
{
    let broker = broker_for(build).await?;
    write(&broker, &["CREATE TABLE note(body TEXT)"]).await?;
    let before = broker.stored_files()?;
    write_cut_off(&broker, &["INSERT INTO note VALUES('in the log')"]).await?;
    let mut added = broker.stored_files()?;
    added.retain(|path, bytes| before.get(path) != Some(bytes));
    assert!(has_log(&added), "the writer left its log behind");

    // `read` compares every stored byte, the log's included; a second read finds it again.
    for _ in 0..2 {
        let results = read(&broker, &["SELECT body FROM note"]).await?;
        assert_eq!(results, json!([{"rows": [["in the log"]]}]));
    }

    write(&broker, &["INSERT INTO note VALUES('after')"]).await?;
    let results = read(&broker, &["SELECT body FROM note"]).await?;
    assert_eq!(results, json!([{"rows": [["in the log"], ["after"]]}]));
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_database_never_created_is_told_apart_from_a_failure() -> Result<(), TestError> {
    let broker = broker_for(build).await?;
    assert_eq!(read(&broker, &["SELECT 1"]).await?, Value::Null);

    // A writer that opened the database and wrote nothing leaves an empty one, which is there.
    write(&broker, &["SELECT 1"]).await?;
    let results = read(&broker, &["SELECT body FROM note"]).await?;
    assert_eq!(
        results,
        json!([{"refused": "Parse error: no such table: note"}])
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn writes_are_refused_by_name_and_change_nothing() -> Result<(), TestError> {
    let broker = broker_for(build).await?;
    write(
        &broker,
        &[
            "CREATE TABLE note(body TEXT)",
            "INSERT INTO note VALUES('kept')",
        ],
    )
    .await?;

    let results = read(
        &broker,
        &[
            "INSERT INTO note VALUES('refused')",
            "CREATE TABLE other(body TEXT)",
            "BEGIN IMMEDIATE",
            "SELECT body FROM note",
        ],
    )
    .await?;
    let refused = json!({ "refused": REFUSED });
    assert_eq!(
        results,
        json!([refused, refused, refused, {"rows": [["kept"]]}])
    );
    Ok(())
}
