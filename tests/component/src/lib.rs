//! A component for `tests/read_only.rs`: one capability that writes the shared database, and may
//! be cut off before its checkpoint, and one that reads it under a read-only storage grant.
use dekopon_provider_sdk::provider::{
    Capability, Code, DurableFiles, Failure, Proposal, Provider, Stdout, Storage, Usage,
};
use dekopon_provider_sdk::{EffectKind, RiskLevel};
use dekopon_turso_sql_io::{
    fill_entropy, read_only_message, trace_snapshot,
    turso_core::{Connection, LimboError},
    with_database, with_database_read_only,
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{fmt, sync::Arc};

#[derive(clap::Parser)]
pub struct Args {}

#[derive(Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct WriteInput {
    statements: Vec<String>,
    /// Trap once the statements have committed, before the closing checkpoint.
    #[serde(default)]
    cut_off: bool,
}

#[derive(Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ReadInput {
    statements: Vec<String>,
}

#[derive(Debug)]
pub struct SqlError(String);
impl fmt::Display for SqlError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}
impl Failure for SqlError {
    fn code(&self) -> Code {
        Code::new("sql")
    }
}
fn failure(stage: &'static str, detail: String) -> SqlError {
    SqlError(format!("{stage}: {detail}"))
}

pub struct Component;
impl Provider for Component {
    const ID: &'static str = "fixture";
    const COMMAND_WORDS: &'static [&'static str] = &["fixture"];
    const DESCRIPTION: &'static str = "Writes and reads the shared database";
    type Args = Args;
    type Capabilities = (Write, Read);
    fn propose(_: Args, _: bool) -> Result<Proposal<Self>, Usage> {
        Err(Usage::new("this component has no command"))
    }
}

pub struct Write;
impl Capability for Write {
    type Provider = Component;
    const NAME: &'static str = "write";
    const DESCRIPTION: &'static str = "Runs statements through with_database";
    const EFFECT: EffectKind = EffectKind::LocalWrite;
    const RISK: RiskLevel = RiskLevel::Medium;
    type Input = WriteInput;
    type Needs = Storage<DurableFiles>;
    type Error = SqlError;

    fn run(
        input: WriteInput,
        storage: Storage<DurableFiles>,
        out: &mut Stdout,
    ) -> Result<(), SqlError> {
        with_database(storage, failure, |connection, _| {
            for sql in &input.statements {
                rows(connection, sql).map_err(|e| failure("write", e.to_string()))?;
            }
            if input.cut_off {
                std::process::abort();
            }
            Ok(())
        })?;
        print(out, &Value::Null)
    }
}

pub struct Read;
impl Capability for Read {
    type Provider = Component;
    const NAME: &'static str = "read";
    const DESCRIPTION: &'static str = "Runs statements through with_database_read_only";
    const EFFECT: EffectKind = EffectKind::ReadOnly;
    const RISK: RiskLevel = RiskLevel::Low;
    type Input = ReadInput;
    type Needs = Storage<DurableFiles>;
    type Error = SqlError;

    /// Prints each statement's rows or its refusal, `null` in their place when there is no
    /// database, and the storage calls that could have changed one.
    fn run(
        input: ReadInput,
        storage: Storage<DurableFiles>,
        out: &mut Stdout,
    ) -> Result<(), SqlError> {
        let results = with_database_read_only(storage, failure, |connection, _| {
            Ok(input
                .statements
                .iter()
                .map(|sql| match rows(connection, sql) {
                    Ok(rows) => json!({ "rows": rows }),
                    Err(error) => json!({ "refused": read_only_message(&error) }),
                })
                .collect::<Vec<_>>())
        })?;
        let trace = trace_snapshot();
        print(
            out,
            &json!({
                "results": results,
                "changes": {
                    "write": trace.write_at,
                    "truncate": trace.truncate,
                    "remove": trace.remove,
                    "sync": trace.sync,
                },
            }),
        )
    }
}

fn rows(connection: &Arc<Connection>, sql: &str) -> Result<Vec<Vec<String>>, LimboError> {
    let rows = connection.prepare(sql)?.run_collect_rows()?;
    Ok(rows
        .iter()
        .map(|row| row.iter().map(ToString::to_string).collect())
        .collect())
}

fn print(out: &mut Stdout, value: &Value) -> Result<(), SqlError> {
    serde_json::to_writer(out, value).map_err(|e| failure("output", e.to_string()))
}

fn entropy02(dest: &mut [u8]) -> Result<(), getrandom02::Error> {
    if fill_entropy(dest) == dest.len() {
        Ok(())
    } else {
        Err(getrandom02::Error::UNSUPPORTED)
    }
}
getrandom02::register_custom_getrandom!(entropy02);

#[unsafe(no_mangle)]
unsafe extern "Rust" fn __getrandom_v03_custom(
    dest: *mut u8,
    len: usize,
) -> Result<(), getrandom03::Error> {
    // SAFETY: getrandom passes a buffer of `len` writable bytes.
    let dest = unsafe { std::slice::from_raw_parts_mut(dest, len) };
    if fill_entropy(dest) == len {
        Ok(())
    } else {
        Err(getrandom03::Error::UNSUPPORTED)
    }
}

#[unsafe(no_mangle)]
unsafe extern "Rust" fn __getrandom_v04_custom(
    dest: *mut u8,
    len: usize,
) -> Result<(), getrandom04::Error> {
    // SAFETY: getrandom passes a buffer of `len` writable bytes.
    let dest = unsafe { std::slice::from_raw_parts_mut(dest, len) };
    if fill_entropy(dest) == len {
        Ok(())
    } else {
        Err(getrandom04::Error::UNSUPPORTED)
    }
}

dekopon_provider_sdk::export!(Component);
