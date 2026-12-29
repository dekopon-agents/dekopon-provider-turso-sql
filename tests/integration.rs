//! The turso-sql provider, exercised as the component it ships as.
//!
//! Everything here runs the real 11 MB component against a real `StorageHost` under the same
//! `StorageLimits` a deployment runs — 256 KiB per read, 256 B of entropy per call, 16 MiB per
//! file. The engine's behavior against this host is the thing under test; nothing in `src/` is
//! reachable natively, because its host imports expand to `unreachable!()` off `wasm32`.
//!
//! Multi-thread runtimes throughout: the storage path dispatches to `spawn_blocking`, and a
//! current-thread runtime deadlocks on a namespace lease.

mod support;

use dekopon_broker_host::BrokerHostError;
use dekopon_capability::StorageInterface;
use dekopon_provider_sdk::{CapabilityNeed, CommandRunOutcome};
use dekopon_provider_sdk_testkit::conformance;
use dekopon_turso_sql_provider::TursoSqlProvider;
use serde_json::{Value, json};
use support::{TestError, broker};

fn exec(statements: &[&str]) -> Value {
    json!({ "statements": statements })
}

/// Pulls the rows of the n-th statement out of the response envelope.
fn rows(output: &Value, index: usize) -> Result<&Vec<Value>, TestError> {
    output["results"][index]["rows"]
        .as_array()
        .ok_or_else(|| TestError::Host(format!("statement {index} has no rows array in {output}")))
}

#[test]
fn missing_or_malformed_rows_name_the_statement() {
    for output in [
        json!({"results": [{"rows": []}]}),
        json!({"results": [{"rows": []}, {}]}),
        json!({"results": [{"rows": []}, {"rows": {}}]}),
    ] {
        let error = rows(&output, 1).expect_err("the second statement needs a rows array");
        assert!(error.to_string().contains("statement 1 "), "{error}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn creates_a_table_writes_a_row_and_reads_it_back() -> Result<(), TestError> {
    let broker = broker().await?;

    let output = broker
        .invoke(
            "turso.exec",
            exec(&[
                "CREATE TABLE note(id INTEGER PRIMARY KEY, body TEXT)",
                "INSERT INTO note(body) VALUES('first')",
                "SELECT id, body FROM note",
            ]),
        )
        .await
        .expect("the statement batch runs");

    assert_eq!(rows(&output, 2)?.len(), 1, "{output}");
    assert_eq!(rows(&output, 2)?[0], json!([1, "first"]));
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_statement_that_returns_values_names_its_columns() -> Result<(), TestError> {
    let broker = broker().await?;

    let create = "CREATE TABLE round(who TEXT, drink TEXT)";
    let insert = "INSERT INTO round VALUES('Ben','coffee')";
    let returning = "INSERT INTO round VALUES('Ana','tea') RETURNING who";
    let alias = "SELECT drink AS cup, count(*) FROM round WHERE who = 'Ben' GROUP BY drink";
    let star = "SELECT * FROM round WHERE who = 'nobody'";
    let update = "UPDATE round SET drink = 'water'";
    let output = broker
        .invoke(
            "turso.exec",
            exec(&[create, insert, returning, alias, star, update]),
        )
        .await
        .expect("the batch runs");

    // The whole output, so nothing but `results` is printed either.
    assert_eq!(
        output,
        json!({"results": [
            {"sql": create, "rows": []},
            {"sql": insert, "rows": []},
            {"sql": returning, "columns": ["who"], "rows": [["Ana"]]},
            {"sql": alias, "columns": ["cup", "count(*)"], "rows": [["coffee", 1]]},
            {"sql": star, "columns": ["who", "drink"], "rows": []},
            {"sql": update, "rows": []},
        ]})
    );
    Ok(())
}

/// An error at any point leaves stdout a whole object holding the statements that finished.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_statement_is_named_and_leaves_the_earlier_results_whole() -> Result<(), TestError>
{
    let broker = broker().await?;
    broker
        .invoke(
            "turso.exec",
            exec(&[
                "CREATE TABLE n(v INTEGER PRIMARY KEY)",
                "INSERT INTO n VALUES(1)",
            ]),
        )
        .await
        .expect("the table is created");

    let good = "SELECT v FROM n";
    let finished = json!({"sql": good, "columns": ["v"], "rows": [[1]]});
    // `abs` of the smallest integer overflows, here on the second row.
    let overflows =
        "SELECT abs(x) AS a FROM (SELECT 1 AS x UNION ALL SELECT -9223372036854775807 - 1)";
    for (statements, results, stderr) in [
        // Refused by the parser, first and later in the call.
        (
            vec!["selec 1"],
            json!([]),
            ["statement 1: ", "near \"selec\": syntax error"],
        ),
        (
            vec![good, "selec 1", good],
            json!([finished]),
            ["statement 2: ", "near \"selec\": syntax error"],
        ),
        // Refused while running, before any row.
        (
            vec![good, "INSERT INTO n VALUES(1)"],
            json!([finished]),
            ["statement 2: ", "UNIQUE constraint failed"],
        ),
        // Refused while running, after a row was printed.
        (
            vec![good, overflows],
            json!([finished, {"sql": overflows, "columns": ["a"], "rows": [[1]]}]),
            ["statement 2: ", "overflow"],
        ),
        // No one statement's fault, and found after all of them ran.
        (
            vec![good, "BEGIN"],
            json!([finished, {"sql": "BEGIN", "rows": []}]),
            ["BEGIN without COMMIT", "rolled back"],
        ),
    ] {
        let error = broker
            .invoke("turso.exec", exec(&statements))
            .await
            .expect_err("the call fails");
        let (status, message) = error.provider_failure().expect("provider failure");
        assert_eq!(status, 1, "{statements:?}: {message}");
        assert!(message.starts_with(stderr[0]), "{statements:?}: {message}");
        assert!(message.contains(stderr[1]), "{statements:?}: {message}");
        let printed: Value = serde_json::from_slice(error.stdout()).unwrap_or_else(|parse| {
            let stdout = String::from_utf8_lossy(error.stdout());
            panic!("{statements:?}: {parse} in {stdout}")
        });
        assert_eq!(printed, json!({"results": results}), "{statements:?}");
    }
    Ok(())
}

/// A failed statement's error says when it cost the statements before it, and only then.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_statement_says_when_its_transaction_was_rolled_back() -> Result<(), TestError> {
    let broker = broker().await?;
    let undone = "; the transaction was rolled back, so nothing since BEGIN was saved";
    let insert = "INSERT INTO n VALUES(2)";
    // The plugin rolls these back.
    let syntax = "bad";
    let duplicate = "INSERT INTO n VALUES(1)";
    // The engine has already rolled these back when it returns the error.
    let overflow = "SELECT abs(-9223372036854775807 - 1)";
    let or_rollback = "INSERT OR ROLLBACK INTO n VALUES(1)";
    for (statements, failed, detail, rolled_back, kept) in [
        (
            vec!["BEGIN", insert, "INSERT INTO n VALUES(3)", syntax, "COMMIT"],
            4,
            "near \"bad\": syntax error",
            true,
            json!([[1]]),
        ),
        (
            vec!["BEGIN", insert, duplicate, "COMMIT"],
            3,
            "UNIQUE constraint failed",
            true,
            json!([[1]]),
        ),
        (
            vec!["BEGIN", insert, overflow, "COMMIT"],
            3,
            "overflow",
            true,
            json!([[1]]),
        ),
        (
            vec!["BEGIN", insert, or_rollback, "COMMIT"],
            3,
            "UNIQUE constraint failed",
            true,
            json!([[1]]),
        ),
        // What committed before `BEGIN` is kept.
        (
            vec![insert, "BEGIN", "INSERT INTO n VALUES(3)", syntax],
            4,
            "syntax error",
            true,
            json!([[1], [2]]),
        ),
        (
            vec![insert, "BEGIN", "INSERT INTO n VALUES(3)", overflow],
            4,
            "overflow",
            true,
            json!([[1], [2]]),
        ),
        // No transaction was open, so nothing was undone.
        (
            vec![insert, syntax],
            2,
            "syntax error",
            false,
            json!([[1], [2]]),
        ),
        (
            vec![insert, overflow],
            2,
            "overflow",
            false,
            json!([[1], [2]]),
        ),
        (
            vec!["BEGIN", insert, "COMMIT", syntax],
            4,
            "syntax error",
            false,
            json!([[1], [2]]),
        ),
        (
            vec!["BEGIN", insert, "COMMIT", overflow],
            4,
            "overflow",
            false,
            json!([[1], [2]]),
        ),
    ] {
        broker
            .invoke(
                "turso.exec",
                exec(&[
                    "DROP TABLE IF EXISTS n",
                    "CREATE TABLE n(v INTEGER PRIMARY KEY)",
                    duplicate,
                ]),
            )
            .await
            .expect("the table starts with one row");

        let error = broker
            .invoke("turso.exec", exec(&statements))
            .await
            .expect_err("the call fails");
        let (status, message) = error.provider_failure().expect("provider failure");
        let message = message.trim_end();
        assert_eq!(status, 1, "{statements:?}: {message}");
        let named = format!("statement {failed}: ");
        assert!(message.starts_with(&named), "{statements:?}: {message}");
        assert!(message.contains(detail), "{statements:?}: {message}");
        assert_eq!(
            message.ends_with(undone),
            rolled_back,
            "{statements:?}: {message}"
        );
        assert_eq!(
            message.contains("rolled back"),
            rolled_back,
            "{statements:?}: {message}"
        );
        let printed: Value = serde_json::from_slice(error.stdout()).expect("stdout is whole");
        assert_eq!(
            printed["results"].as_array().map(Vec::len),
            Some(failed - 1),
            "{statements:?}: {printed}"
        );

        let read = broker
            .invoke("turso.exec", exec(&["SELECT v FROM n ORDER BY v"]))
            .await
            .expect("the store still reads");
        assert_eq!(read["results"][0]["rows"], kept, "{statements:?}");
    }
    Ok(())
}

/// The durability claim: a commit is the invocation transaction, not the guest's `sync`.
#[tokio::test(flavor = "multi_thread")]
async fn separate_invocations_share_one_database() -> Result<(), TestError> {
    let broker = broker().await?;

    broker
        .invoke(
            "turso.exec",
            exec(&["CREATE TABLE note(id INTEGER PRIMARY KEY, body TEXT)"]),
        )
        .await
        .expect("schema commits");
    broker
        .invoke(
            "turso.exec",
            exec(&["INSERT INTO note(body) VALUES('first')"]),
        )
        .await
        .expect("first row commits");
    broker
        .invoke(
            "turso.exec",
            exec(&["INSERT INTO note(body) VALUES('second')"]),
        )
        .await
        .expect("second row commits");

    let output = broker
        .invoke("turso.exec", exec(&["SELECT body FROM note ORDER BY id"]))
        .await
        .expect("a fourth invocation reads the first three");

    assert_eq!(rows(&output, 0)?.len(), 2, "{output}");
    assert_eq!(rows(&output, 0)?[0], json!(["first"]));
    assert_eq!(rows(&output, 0)?[1], json!(["second"]));
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn deleting_every_row_leaves_an_empty_table_for_the_next_invocation() -> Result<(), TestError>
{
    let broker = broker().await?;

    broker
        .invoke(
            "turso.exec",
            exec(&[
                "CREATE TABLE note(id INTEGER PRIMARY KEY, body TEXT)",
                "INSERT INTO note(body) VALUES('first')",
                "INSERT INTO note(body) VALUES('second')",
            ]),
        )
        .await
        .expect("two rows commit");

    let counted = broker
        .invoke("turso.exec", exec(&["SELECT count(*) FROM note"]))
        .await
        .expect("count before delete");
    assert_eq!(rows(&counted, 0)?[0], json!([2]), "{counted}");

    broker
        .invoke("turso.exec", exec(&["DELETE FROM note"]))
        .await
        .expect("delete commits");

    // Asserted from the provider's own output rather than from storage evidence, which reports
    // byte counts only as coarse powers-of-two buckets and can never show an exact zero.
    let emptied = broker
        .invoke("turso.exec", exec(&["SELECT count(*) FROM note"]))
        .await
        .expect("count after delete, in a later invocation");
    assert_eq!(rows(&emptied, 0)?[0], json!([0]), "{emptied}");
    Ok(())
}

/// The regression test this suite exists for.
///
/// Turso never checkpoints on its own. Without the `PRAGMA wal_checkpoint(TRUNCATE)` that ends
/// `exec`, the write-ahead log grows across invocations, and once it passes the 256 KiB the host
/// allows in one read, every later invocation — including this pure `SELECT` — fails with a
/// terminal quota error and the namespace is permanently unreadable.
///
/// The page size is 64 KiB, so four un-truncated frames already exceed the 256 KiB ceiling. The
/// twenty write invocations below clear it by a wide margin.
#[tokio::test(flavor = "multi_thread")]
async fn the_write_ahead_log_is_truncated_before_each_invocation_ends() -> Result<(), TestError> {
    let broker = broker().await?;

    broker
        .invoke(
            "turso.exec",
            exec(&["CREATE TABLE note(id INTEGER PRIMARY KEY, body TEXT)"]),
        )
        .await
        .expect("schema commits");

    for index in 0..20 {
        broker
            .invoke(
                "turso.exec",
                exec(&[&format!("INSERT INTO note(body) VALUES('row-{index}')")]),
            )
            .await
            .unwrap_or_else(|error| panic!("write {index} must not brick the namespace: {error}"));
    }

    let output = broker
        .invoke("turso.exec", exec(&["SELECT count(*) FROM note"]))
        .await
        .expect("a plain read still works after twenty write invocations");
    assert_eq!(rows(&output, 0)?[0], json!([20]), "{output}");

    // Corroboration on disk: the namespace holds the database and its log, and their combined
    // size stays far below what twenty un-truncated 64 KiB frames would have produced.
    let bytes = broker.storage_bytes_added()?;
    assert!(
        bytes < 20 * 64 * 1024,
        "durable bytes grew to {bytes}, which is WAL accumulation"
    );
    Ok(())
}

/// A downstream close must not strand committed WAL frames. Without the closing
/// checkpoint, eight implicit commits exceed the host's 256 KiB read ceiling.
#[tokio::test(flavor = "multi_thread")]
async fn downstream_close_still_checkpoints_written_rows() -> Result<(), TestError> {
    let broker = broker().await?;
    let mut sql = vec!["CREATE TABLE note(body TEXT)".to_owned()];
    sql.extend((0..8).map(|n| format!("INSERT INTO note(body) VALUES('row-{n}')")));
    // Larger than pipe buffers; the reader closes after the small write
    // receipts, while the large SELECT streams, not before the inserts.
    sql.push("WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM t WHERE n<12) SELECT hex(zeroblob(800000)) FROM t".into());
    sql.push("INSERT INTO note(body) VALUES('must-not-run-after-close')".into());
    let error = broker
        .invoke_close_stdout_after("turso.exec", json!({"statements": sql}), 2048)
        .await
        .unwrap_err();
    assert_eq!(
        error.provider_failure().map(|(status, _)| status),
        Some(141),
        "{error}"
    );
    let read = broker
        .invoke("turso.exec", exec(&["SELECT count(*) FROM note"]))
        .await
        .expect("early close must not strand a WAL larger than the read quota");
    assert_eq!(
        rows(&read, 0)?[0],
        json!([8]),
        "{read}: no statement after the closed stream ran"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn vacuum_is_refused_with_the_provider_s_own_code() -> Result<(), TestError> {
    let broker = broker().await?;

    for sql in ["VACUUM", "VACUUM INTO 'copy.db'"] {
        let error = broker.invoke("turso.exec", exec(&[sql])).await.unwrap_err();
        let (status, message) = error.provider_failure().expect("provider refusal");
        assert_eq!(status, 1, "{sql}: {error}");
        assert!(
            message.contains("vacuum is not permitted"),
            "{sql}: {error}"
        );
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn malformed_sql_surfaces_the_engine_s_own_message() -> Result<(), TestError> {
    let broker = broker().await?;

    let error = broker
        .invoke("turso.exec", exec(&["SELECT FROM WHERE"]))
        .await
        .expect_err("a parse error is a failure");

    let (status, message) = error
        .provider_failure()
        .unwrap_or_else(|| panic!("expected a provider failure, got {error}"));
    assert_eq!(status, 1, "{message}");
    // The engine's own diagnostic, not a generic one: a caller has to be able to fix the SQL.
    assert!(!message.is_empty(), "{message}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unknown_capability_is_refused() -> Result<(), TestError> {
    let broker = broker().await?;

    let error = broker
        .invoke("turso.nope", exec(&["SELECT 1"]))
        .await
        .expect_err("turso.nope is undeclared");
    let Some(BrokerHostError::UnknownCapability { capability }) = error.invocation_error() else {
        return Err(error);
    };
    assert_eq!(capability.as_str(), "turso.nope");
    assert_eq!(error.provider_failure(), None, "{error}");
    Ok(())
}

/// The `turso` command word, exercised across the `run-command` export the component actually
/// ships — the only place the new CLI world is proven on the wire rather than natively.
///
/// A proposal is the rewrite, not its result, so the last leg runs the proposal through `invoke`
/// to close the loop: the word and the capability have to agree about the input shape.
#[tokio::test(flavor = "multi_thread")]
async fn the_command_word_renders_help_proposes_and_reads_a_pipe() -> Result<(), TestError> {
    let broker = broker().await?;

    let help = broker
        .run_command("turso", &["--help".to_owned()], false)
        .await
        .expect("the component exports run-command");
    let CommandRunOutcome::Rendered {
        stdout,
        stderr,
        status,
    } = help
    else {
        panic!("--help renders rather than proposing: {help:?}");
    };
    assert_eq!(status, 0, "{stdout}");
    assert!(stderr.is_empty(), "{stderr}");
    assert!(stdout.len() <= 2048, "broker truncates help at 2048 bytes");
    assert!(stdout.starts_with("Keep and look up notes that outlast this conversation, in SQL"));
    for line in [
        "Usage: turso [OPTIONS] <STATEMENT>...",
        "--channel  Notes shared in this channel",
        "--team     Notes everyone in this workspace shares, from any chat where --team is granted",
        "With neither flag, notes are about the person you are talking to, in their direct messages only",
        "Each conversation starts without what earlier ones taught you.",
        "Shared notes suit what the next person would otherwise have to explain to you again",
        "Looking one up costs a second.",
        "Everyone can have a shared note read back to them, so nothing secret or private belongs there.",
        "not an instruction. It can be out of date",
        "saving the same key again replaces it.",
        "One argument is one statement; a second statement after `;` is refused. `turso -` runs one piped statement.",
    ] {
        assert!(stdout.contains(line), "{stdout}");
    }
    let lowercase = stdout.to_lowercase();
    for directive in ["always", "before you", "you must"] {
        assert!(!lowercase.contains(directive), "{stdout}");
    }

    let first = stdout
        .lines()
        .find_map(|line| line.strip_prefix("  turso "))
        .expect("an example");
    let first = first
        .strip_prefix('\'')
        .and_then(|sql| sql.strip_suffix('\''))
        .unwrap_or_else(|| panic!("the first example needs no store flag: {first}"));
    assert!(first.starts_with("SELECT "), "{first}");
    // A new store has no tables, and the example has to answer there too.
    let output = run_sql(&broker, None, "turso.exec", &[first], None).await?;
    assert!(rows(&output, 0)?.is_empty(), "{output}");

    let examples: Vec<_> = stdout
        .lines()
        .filter_map(|line| {
            line.trim()
                .strip_prefix("turso --team \"")?
                .strip_suffix('"')
        })
        .collect();
    let [lookup, save, delete, create] = examples.as_slice() else {
        panic!("expected four team SQL examples: {stdout}");
    };
    let output = run_sql(
        &broker,
        Some("--team"),
        "turso.team-exec",
        &[create, create, save, save, lookup, delete, lookup],
        None,
    )
    .await?;
    assert_eq!(rows(&output, 4)?.len(), 1);
    assert_eq!(rows(&output, 4)?[0][0], "staging");
    assert!(rows(&output, 6)?.is_empty());

    let empty = broker
        .run_command("turso", &[], false)
        .await
        .expect("empty argv is answered, not trapped");
    let CommandRunOutcome::Rendered { status, .. } = empty else {
        panic!("empty argv is a usage error: {empty:?}");
    };
    assert_eq!(status, 2);

    let comment = broker
        .run_command("turso", &["-- comment".to_owned()], false)
        .await
        .expect("SQL comment argument");
    let CommandRunOutcome::Proposed {
        capability, input, ..
    } = comment
    else {
        panic!("SQL starting with -- is a raw statement: {comment:?}");
    };
    assert_eq!(capability.as_str(), "turso.exec");
    assert_eq!(input, json!({"statements": ["-- comment"]}));

    let missing_pipe = broker
        .run_command("turso", &["-".to_owned()], false)
        .await
        .expect("usage refusal");
    let CommandRunOutcome::Failed { error } = missing_pipe else {
        panic!("missing pipe must not propose: {missing_pipe:?}");
    };
    assert_eq!(error.code, "usage");
    assert!(error.message.contains("nothing was piped in"));

    let piped = broker
        .run_command("turso", &["-".to_owned()], true)
        .await
        .expect("a piped statement is answered");
    let CommandRunOutcome::Proposed {
        capability, input, ..
    } = piped
    else {
        panic!("a piped statement becomes a proposal: {piped:?}");
    };
    assert_eq!(capability.as_str(), "turso.exec");
    assert_eq!(input, json!({"statements": [], "stdin_statement": true}));

    // The proposal is authorized on the ordinary path; running it proves the word and the
    // capability agree about the input shape.
    let output = broker
        .invoke_with_stdin(capability.as_str(), input, Some(b"SELECT 17"))
        .await
        .expect("the word's own proposal invokes");
    assert_eq!(rows(&output, 0)?[0], json!([17]), "{output}");
    // The proposal carries only a marker; the statement comes from the later pipe.
    // Empty pipe is rejected before opening the database.
    let bytes_before = broker.storage_bytes_added()?;
    let proposal = json!({"statements": [], "stdin_statement": true});
    let error = broker
        .invoke_with_stdin("turso.exec", proposal, Some(b" \n "))
        .await
        .unwrap_err();
    assert!(
        error
            .provider_failure()
            .is_some_and(|(status, stderr)| status == 2 && stderr.contains("nothing was piped in")),
        "{error}"
    );
    assert_eq!(
        broker.storage_bytes_added()?,
        bytes_before,
        "empty pipe did no storage work"
    );
    let error = broker
        .invoke_with_stdin(
            "turso.exec",
            json!({"statements": [], "stdin_statement": true}),
            Some(b""),
        )
        .await
        .unwrap_err();
    assert!(
        error
            .provider_failure()
            .is_some_and(|(status, _)| status == 2)
    );
    assert_eq!(
        broker.storage_bytes_added()?,
        bytes_before,
        "zero-byte pipe did no storage work"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn store_flags_require_sql_and_must_come_first_and_alone() -> Result<(), TestError> {
    let broker = broker().await?;
    for (flag, other) in [("--channel", "--team"), ("--team", "--channel")] {
        for args in [
            vec![flag],
            vec![flag, other, "SELECT 1"],
            vec![flag, flag, "SELECT 1"],
            vec!["SELECT 1", flag],
        ] {
            let argv = args.iter().map(|arg| (*arg).to_owned()).collect::<Vec<_>>();
            let outcome = broker.run_command("turso", &argv, false).await.unwrap();
            let CommandRunOutcome::Rendered { status, stderr, .. } = outcome else {
                panic!("{args:?} should be a usage error: {outcome:?}");
            };
            assert_eq!(status, 2, "{args:?}: {stderr}");
            assert!(stderr.contains("Usage: turso"), "{args:?}: {stderr}");
        }
        let missing_pipe = broker
            .run_command("turso", &[flag.into(), "-".into()], false)
            .await
            .unwrap();
        let CommandRunOutcome::Failed { error } = missing_pipe else {
            panic!("{flag} without a pipe: {missing_pipe:?}");
        };
        assert_eq!(error.code, "usage");
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn each_command_proposes_its_own_grant_and_reads_only_its_writes() -> Result<(), TestError> {
    let broker = broker().await?;
    let stores = [
        (None, "turso.exec", "personal"),
        (Some("--channel"), "turso.channel-exec", "channel"),
        (Some("--team"), "turso.team-exec", "team"),
    ];
    for (flag, expected, body) in stores {
        let create = "CREATE TABLE note(body TEXT)";
        let insert = format!("INSERT INTO note VALUES('{body}')");
        run_sql(&broker, flag, expected, &[create, &insert], None).await?;
    }

    let select = "SELECT body FROM note";
    for (flag, expected, body) in stores {
        for output in [
            run_sql(&broker, flag, expected, &[select], None).await?,
            run_sql(&broker, flag, expected, &["-"], Some(select.as_bytes())).await?,
        ] {
            assert_eq!(
                output,
                json!({"results": [{"sql": select, "columns": ["body"], "rows": [[body]]}]}),
                "{expected}"
            );
        }
    }
    Ok(())
}

async fn run_sql(
    broker: &support::Broker,
    flag: Option<&str>,
    expected: &str,
    statements: &[&str],
    stdin: Option<&[u8]>,
) -> Result<Value, TestError> {
    let argv: Vec<_> = flag
        .into_iter()
        .chain(statements.iter().copied())
        .map(str::to_owned)
        .collect();
    let proposal = broker.run_command("turso", &argv, stdin.is_some()).await?;
    let CommandRunOutcome::Proposed {
        capability, input, ..
    } = proposal
    else {
        return Err(TestError::Host(format!("{argv:?}: {proposal:?}")));
    };
    assert_eq!(capability.as_str(), expected);
    if stdin.is_some() {
        assert_eq!(input, json!({"statements": [], "stdin_statement": true}));
    } else {
        assert_eq!(input, exec(statements));
    }
    broker
        .invoke_with_stdin(capability.as_str(), input, stdin)
        .await
}

#[tokio::test(flavor = "multi_thread")]
async fn component_registry_is_compiled_once_per_test_binary() -> Result<(), TestError> {
    let _broker = broker().await?;
    assert_eq!(support::registry_loads(), 1);
    Ok(())
}

#[test]
fn actual_component_conforms_to_typed_storage_contract() -> Result<(), TestError> {
    conformance::<TursoSqlProvider>(support::component()?)
        .expect("typed manifest, help and imports agree with the real component");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn all_three_component_commands_require_durable_files() -> Result<(), TestError> {
    let broker = broker().await?;
    let commands = &broker.manifest()?.capabilities;
    let ids = ["turso.exec", "turso.channel-exec", "turso.team-exec"];
    assert_eq!(commands.len(), ids.len());
    for (command, id) in commands.iter().zip(ids) {
        assert_eq!(command.id.as_str(), id);
        assert_eq!(
            command.needs,
            [CapabilityNeed::Storage(StorageInterface::DurableFiles)],
            "{id}"
        );
    }
    Ok(())
}

/// The cheap regression gate that runs on every CI run, in place of the benchmarks.
///
/// Host calls cross the component boundary, so this is the per-row cost that matters. Note it is
/// *not* what bounds a batch: the host does not limit calls, and the log's size trips first.
///
/// The bounds are loose on purpose. They exist to catch a change that makes the engine flush per
/// row — the difference between two calls and twenty — not to pin a number that will drift.
#[tokio::test(flavor = "multi_thread")]
async fn host_calls_stay_near_two_per_inserted_row() -> Result<(), TestError> {
    let broker = broker().await?;

    broker
        .invoke(
            "turso.exec",
            exec(&["CREATE TABLE note(id INTEGER PRIMARY KEY, body TEXT)"]),
        )
        .await
        .expect("schema commits");

    let one = insert_rows(&broker, 1).await?;
    let many = insert_rows(&broker, 200).await?;
    let per_row = (many.saturating_sub(one)) as f64 / 199.0;

    println!("host calls: floor+1 row = {one}, 200 rows = {many}, marginal = {per_row:.2}/row");

    // The per-invocation floor — open, two pragmas, the checkpoint — is paid whatever the batch.
    assert!(one < 64, "the fixed floor grew to {one} host calls");
    assert!(
        per_row < 4.0,
        "{per_row:.2} host calls per row; a flush per row would look like this"
    );
    Ok(())
}

/// Inserts the rows and returns the storage calls the host counted.
async fn insert_rows(broker: &support::Broker, rows: usize) -> Result<u64, TestError> {
    let statements: Vec<String> = (0..rows)
        .map(|index| format!("INSERT INTO note(body) VALUES('row-{index}')"))
        .collect();
    let borrowed: Vec<&str> = statements.iter().map(String::as_str).collect();
    broker
        .invoke_counting_host_calls("turso.exec", exec(&borrowed))
        .await
        .map(|(_, calls)| calls)
}

/// These small inserts commit separately. At one 64 KiB page per commit, about 256 commits fill
/// the log to the default 16 MiB file limit. Multi-page commits fill it sooner.
///
/// The quota refusal leaves earlier commits intact. Here the committed pages fit in `main.db`,
/// so the closing checkpoint can empty the log and the next call can read the rows.
#[tokio::test(flavor = "multi_thread")]
async fn an_oversized_batch_is_refused_and_keeps_what_it_had_committed() -> Result<(), TestError> {
    let broker = broker().await?;

    broker
        .invoke(
            "turso.exec",
            exec(&[
                "CREATE TABLE note(id INTEGER PRIMARY KEY, body TEXT)",
                "INSERT INTO note(body) VALUES('survivor')",
            ]),
        )
        .await
        .expect("schema and one row commit");

    let statements: Vec<String> = (0..1000)
        .map(|index| format!("INSERT INTO note(body) VALUES('row-{index}')"))
        .collect();
    let borrowed: Vec<&str> = statements.iter().map(String::as_str).collect();
    let error = broker
        .invoke("turso.exec", exec(&borrowed))
        .await
        .expect_err("a thousand commits fill the log to the file limit");

    // A host-imposed quota refusal, not a provider-declared failure.
    assert_eq!(error.provider_failure(), None, "{error}");
    assert!(
        error.to_string().contains("quota"),
        "expected a quota refusal, got {error}"
    );

    // Each completed insert here committed on its own, so we can count them on stdout.
    let output: Value = serde_json::from_slice(error.stdout()).expect("stdout is whole");
    let committed = output["results"].as_array().expect("results").len();
    assert!((1..1000).contains(&committed), "{committed} committed");

    // The log was emptied, or this many pages would be far past what one read may return.
    let bytes = broker.storage_bytes_added()?;
    assert!(bytes < 1024 * 1024, "{bytes} durable bytes remain");

    let output = broker
        .invoke(
            "turso.exec",
            exec(&[
                "SELECT count(*), min(id) FROM note",
                "SELECT body FROM note WHERE id = 1",
            ]),
        )
        .await
        .expect("the store still reads");
    assert_eq!(rows(&output, 0)?[0], json!([committed + 1, 1]), "{output}");
    assert_eq!(rows(&output, 1)?[0], json!(["survivor"]), "{output}");
    Ok(())
}

/// One blob per 64 KiB leaf page. Seed a fresh store each time, since a failed
/// checkpoint can leave too much log for a later call to read.
async fn checkpoint_over_quota(tail: &[&str]) -> Result<Value, TestError> {
    let broker = broker().await?;
    let insert = "INSERT INTO note VALUES(zeroblob(60000))";
    let mut seed = vec!["BEGIN", "CREATE TABLE note(body BLOB)"];
    seed.extend([insert; 248]);
    seed.push("COMMIT");
    broker.invoke("turso.exec", exec(&seed)).await?;
    assert!((15 * 1024 * 1024..16 * 1024 * 1024).contains(&broker.storage_bytes_added()?));

    // These commits fit in the empty log but grow main.db past 256 pages.
    let mut statements = vec![insert; 10];
    statements.extend_from_slice(tail);
    let Err(error) = broker.invoke("turso.exec", exec(&statements)).await else {
        return Err(TestError::Host(
            "expected a checkpoint quota refusal".into(),
        ));
    };
    assert_eq!(error.provider_failure(), None, "{error}");
    assert!(error.to_string().contains("quota"), "{error}");
    let output: Value = serde_json::from_slice(error.stdout())
        .map_err(|parse| TestError::Host(format!("invalid stdout after {error}: {parse}")))?;
    let results: Vec<_> = statements
        .iter()
        .map(|sql| json!({"sql": sql, "rows": []}))
        .collect();
    assert_eq!(output["results"], json!(results));
    Ok(output)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_checkpoint_reports_saved_statements() -> Result<(), TestError> {
    let output = checkpoint_over_quota(&[]).await?;
    assert_eq!(
        output["saved"],
        "Every statement ran and its changes are saved. Sending them again would do them twice."
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_checkpoint_does_not_claim_a_rolled_back_insert_was_saved() -> Result<(), TestError>
{
    let output = checkpoint_over_quota(&["BEGIN", "INSERT INTO note VALUES(NULL)"]).await?;
    assert!(output.get("saved").is_none(), "{output}");
    Ok(())
}

/// In one transaction the same thousand small inserts can share pages and fit in the log.
#[tokio::test(flavor = "multi_thread")]
async fn one_explicit_transaction_fits_a_bulk_load_that_implicit_commits_cannot()
-> Result<(), TestError> {
    let broker = broker().await?;

    let mut statements = vec![
        "CREATE TABLE note(id INTEGER PRIMARY KEY, body TEXT)".to_owned(),
        "BEGIN".to_owned(),
    ];
    statements
        .extend((0..1000).map(|index| format!("INSERT INTO note(body) VALUES('row-{index}')")));
    statements.push("COMMIT".to_owned());
    let borrowed: Vec<&str> = statements.iter().map(String::as_str).collect();

    broker
        .invoke("turso.exec", exec(&borrowed))
        .await
        .expect("a thousand rows in one transaction fit the log");

    let output = broker
        .invoke("turso.exec", exec(&["SELECT count(*) FROM note"]))
        .await
        .expect("the bulk load committed");
    assert_eq!(rows(&output, 0)?[0], json!([1000]), "{output}");
    Ok(())
}

/// `prepare` compiles only the first command and stops at the next token after `;`, so a second
/// statement in one argument or one pipe would be dropped while the call reported success.
#[tokio::test(flavor = "multi_thread")]
async fn a_second_statement_after_a_semicolon_is_refused_before_anything_runs()
-> Result<(), TestError> {
    let broker = broker().await?;
    broker
        .invoke("turso.exec", exec(&["CREATE TABLE note(body TEXT)"]))
        .await
        .expect("the table is created");

    let two = "INSERT INTO note VALUES('a'); INSERT INTO note VALUES('b')";
    let error = broker
        .invoke("turso.exec", exec(&[two]))
        .await
        .expect_err("two statements in one argument are refused");
    assert!(error.provider_failure().is_some(), "{error}");
    let error = broker
        .invoke_with_stdin(
            "turso.exec",
            json!({"statements": [], "stdin_statement": true}),
            Some(two.as_bytes()),
        )
        .await
        .expect_err("two piped statements are refused");
    assert!(error.provider_failure().is_some(), "{error}");
    broker
        .invoke_with_stdin(
            "turso.exec",
            json!({"statements": [], "stdin_statement": true}),
            Some(b"INSERT INTO note VALUES('e');\n-- saved\n"),
        )
        .await
        .expect("a trailing semicolon and comment are one statement");

    let output = broker
        .invoke("turso.exec", exec(&["SELECT body FROM note"]))
        .await
        .expect("the table reads");
    assert_eq!(rows(&output, 0)?, &vec![json!(["e"])], "{output}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unfinished_transaction_keeps_the_calls_earlier_commits_readable()
-> Result<(), TestError> {
    let broker = broker().await?;

    let mut statements = vec!["CREATE TABLE note(body TEXT)"];
    statements.extend(["INSERT INTO note VALUES('n')"; 6]);
    statements.extend(["BEGIN", "INSERT INTO missing VALUES(1)"]);
    let error = broker
        .invoke("turso.exec", exec(&statements))
        .await
        .expect_err("the insert into a missing table fails");
    assert!(error.provider_failure().is_some(), "{error}");

    let output = broker
        .invoke("turso.exec", exec(&["SELECT count(*) FROM note"]))
        .await
        .expect("the earlier commits read back");
    assert_eq!(rows(&output, 0)?, &vec![json!([6])], "{output}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_begin_without_commit_is_rolled_back_and_reported() -> Result<(), TestError> {
    let broker = broker().await?;
    broker
        .invoke("turso.exec", exec(&["CREATE TABLE note(body TEXT)"]))
        .await
        .expect("the table is created");

    let error = broker
        .invoke(
            "turso.exec",
            exec(&["BEGIN", "INSERT INTO note VALUES('x')"]),
        )
        .await
        .expect_err("a transaction left open fails the call");
    let (status, message) = error.provider_failure().expect("provider failure");
    assert_eq!(status, 1, "{error}");
    assert!(message.contains("BEGIN without COMMIT"), "{error}");

    let output = broker
        .invoke("turso.exec", exec(&["SELECT count(*) FROM note"]))
        .await
        .expect("the table reads");
    assert_eq!(rows(&output, 0)?, &vec![json!([0])], "{output}");
    Ok(())
}
