# Turso SQL provider

SQLite-compatible SQL inside a Wasm component, backed by broker-owned durable files.

The engine is [`turso_core`](https://github.com/tursodatabase/turso) — a pure-Rust SQLite rewrite —
compiled to `wasm32-unknown-unknown` from the [`dekopon-agents/turso`](https://github.com/dekopon-agents/turso)
fork. It reaches storage, entropy, and both clocks only through
`dekopon:storage/durable-files@0.1.1`. The component also imports
`dekopon:stdio/streams@0.1.0` for invocation-time stdin and streamed stdout; no WASI,
JS interop, or C.

| Command | Capability | Use this store for |
|---|---|---|
| `turso` | `turso.exec` | Notes about one person. |
| `turso --channel` | `turso.channel-exec` | Notes about this channel. |
| `turso --team` | `turso.team-exec` | Notes about how the team or a shared system works. |

All three are `local-write` capabilities. Each takes an ordered array of SQL statements and
streams one JSON object to stdout, holding each statement's column names and rows.

```json
{"statements":["CREATE TABLE IF NOT EXISTS note(id INTEGER PRIMARY KEY, body TEXT)","INSERT INTO note(body) VALUES('first')","SELECT id, body FROM note"]}
```

```json
{"results":[{"sql":"CREATE TABLE IF NOT EXISTS note(id INTEGER PRIMARY KEY, body TEXT)","rows":[]},{"sql":"INSERT INTO note(body) VALUES('first')","rows":[]},{"sql":"SELECT id, body FROM note","columns":["id","body"],"rows":[[1,"first"]]}]}
```

`columns` is left out for a statement that returns none, such as a plain `INSERT`.

When a statement fails, the call stops there. Stdout is still a whole object holding the statements
that finished, stderr names the one that failed, and the exit code is not 0:

```console
$ turso 'SELECT 1 AS one' 'selec 1'
{"results":[{"sql":"SELECT 1 AS one","columns":["one"],"rows":[[1]]}]}
statement 2: near "selec": syntax error
```

A `SELECT` that fails partway also shows the rows it had already streamed. A host quota refusal
stops the component itself, so it can still cut stdout short.

**Wrap bulk writes in a transaction.** A statement sent outside `BEGIN` commits on its own, and a
commit writes a whole 64 KiB page — so the write budget is spent per *statement*, not per row, and
roughly 256 of them exhaust `max_write_bytes_per_invocation` (16 MiB) no matter how little each one
writes. Two hundred single-row inserts fit; four hundred do not, and the evidence is identical to a
thousand because the ceiling is reached at the same statement either way. The same thousand rows
between one `BEGIN` and one `COMMIT` land comfortably, since they share pages:

```json
{"statements":["BEGIN","INSERT INTO note(body) VALUES('a')","INSERT INTO note(body) VALUES('b')","COMMIT"]}
```

Host calls are not what binds — about two per inserted row over a fixed floor of roughly thirty,
still under a seventh of the 4096 ceiling when the write budget runs out.

**An invocation that trips the write ceiling takes the namespace with it.** The storage host
applies writes per host call and has no invocation rollback, so the frames a dying batch already
committed stay in the write-ahead log, the closing checkpoint never runs, and the log is then
larger than `max_read_bytes_per_call` — the terminal condition described below. Every later
invocation, including a pure `SELECT`, is refused for quota, and nothing can recover it: reading
the log is itself the call that gets refused. Stay inside the budget, and wrap bulk loads in a
transaction so that the budget is one page rather than one per statement.

A call that ends inside `BEGIN` — a statement failed mid-transaction, or `COMMIT` never came — is
rolled back before the closing checkpoint, so the statements that committed earlier in the same
call are kept and the log is still truncated. The call fails either way: with the statement's own
error, or with `open-transaction` ("BEGIN without COMMIT; rolled back") when every statement ran.

## The `turso` command word

Choose at most one store flag before the SQL. Each invocation proposes just the corresponding
capability for broker authorization. Pass one statement per argument or use `-` for one piped
statement with any of the three stores.

```console
turso 'CREATE TABLE note(id INTEGER PRIMARY KEY, body TEXT)' 'SELECT * FROM note'
turso --channel 'SELECT 1'
echo 'SELECT 1' | turso --team -
turso --help          # the usage page, exit 0
turso                 # the usage page on stderr, exit 2
echo 'SELECT 1' | turso -
```

`turso -` proposes only a stdin marker; after broker authorization it reads one bounded piped
statement at invocation, rejecting an empty pipe before opening the database. It runs *one*
statement, the piped value verbatim. It is not a script runner: `prepare` compiles only the first
statement it finds, so an argument or piped value holding a second statement after `;` is refused
with `invalid-input` before the database is opened, and nothing in the call runs. The engine's own
parser decides where a statement ends, so a trailing `;`, whitespace or `-- comment` is fine and a
`;` inside a string literal is not a separator. Send a script as one argument per statement instead.

## What the engine actually does

Turso is WAL-only. It does not implement a rollback journal, `PRAGMA journal_mode = DELETE` is a
silent no-op that returns `wal`, and upstream has stated it does not plan to add one. It opens
exactly two durable files, `main.db` and `main.db-wal`.

It never requests shared memory on this target. Turso's shared-memory WAL backend is gated behind a
`cfg` that requires a 64-bit Unix or Windows host, so on `wasm32-unknown-unknown` the module is not
compiled at all and the in-process coordination backend — whose WAL index is an ordinary heap
hashmap — is selected unconditionally. `IO::supports_shared_wal_coordination` is additionally
pinned to `false` here, and `open_file` refuses any `-shm`/`-tshm` name outright, so an upstream
change cannot silently introduce a sidecar this adapter does not maintain.

`durable-files` has no lock operation, and `turso_core` never calls `File::lock_file` on this
target, so the adapter's `lock_file` and `unlock_file` succeed without a host call. The component
imports no lock function and loads on `dekopon:storage` 0.1.0 and 0.1.1 hosts alike.

Durability is the host call, not the guest's `sync` and not the invocation. Each `write-at`,
`truncate`, and `remove` is applied as it is made, and a failed invocation is not rolled back —
which is what makes an over-budget batch terminal rather than merely refused.

## Three things that will bite a modification

**The WAL must be truncated before the invocation ends.** Turso never checkpoints on its own. Left
alone the log grows without bound, and once it exceeds the host's `max_read_bytes_per_call`
(256 KiB by default) *every* later invocation — including a pure `SELECT` — fails with a terminal
quota error and the namespace becomes permanently unreadable. `PRAGMA wal_checkpoint(TRUNCATE)` at
the end of `exec` holds it at zero bytes. Removing that line ships something that passes its tests
and dies in week two.

**Reads must be zero-filled by the adapter.** `durable-files` returns only the bytes that exist and
the contract delegates the zero-fill to its caller. Turso treats any short read as a hard
`CompletionError::ShortRead`, so `pread` fills the tail itself.

**Entropy must be chunked.** The host caps one `random-bytes` call at `max_entropy_bytes_per_call`
(256 bytes) and rejects anything larger rather than returning a short buffer, so an unchunked
request leaves the destination silently unfilled.

## What is not available

No full-text search. `tantivy` is `cfg(not(target_family = "wasm"))`-gated upstream, so `MATCH` and
the `fts` module are absent. A provider that needs search maintains its own inverted-index table.

No `VACUUM`. Plain `VACUUM` rewrites the whole file inside one invocation's byte budget, and
`VACUUM INTO` opens its destination on a hardcoded platform IO rather than the injected one. Both
are refused at the SQL boundary.

`datetime('now','localtime')` returns UTC. The fork drops chrono's `wasmbind`, which is what a
sandbox with no timezone database should do, but it is a silent divergence from SQLite.

## Using it

The component grants nothing on its own. Configure a separate Cedar permit and storage
constraints (scope, byte and entropy budgets, and quota) for each capability you enable.
The intended scopes are `instance` for personal notes, `space` for channel notes and `team`
for team notes. Channel notes require a channel mapped to a space, and team notes require
a broker that supports team storage. The broker opens the store named by the grant.
The SQL input carries no scope or identifiers.
See [the broker's configuration reference](https://github.com/dekopon-agents/dekopon/blob/main/crates/dekopon-brokerd/README.md).

Drop `turso-sql-provider.wasm` into a provider directory the broker loads:

```yaml
providers:
  - /opt/dekopon/providers
```

It is not shipped in the Dekopon container image. An 8 MB SQL engine is not something every
deployment should carry, so fetch the release asset for the tag you want and stage it yourself.

## Building

The provider builds the `turso` component, including its SDK exports and
custom entropy registrations. Consumers link the `dekopon-turso-sql-io` package
(in `io/`) by git revision; it is rlib-only and defines neither component exports
nor entropy registrations. A wasm cdylib consumer was linked with its own
getrandom 0.2 and 0.3 custom registrations; Cargo also located this workspace
member by git revision. The adapter supplies the two clock seams the Turso fork
declares. Consumers provide the entropy registrations needed by their own wasm
graph. Use `dekopon_turso_sql_io::with_database` to install authorized storage,
open `main.db` with the provider's PRAGMAs, and checkpoint its WAL even when
SQL/output fails.

A capability that only looks things up can ask for read-only storage and use
`dekopon_turso_sql_io::with_database_read_only`. It takes the same handle and
closure, never writes, and reads rows a cut-off writer left in the WAL without
touching the log. It returns `Ok(None)` when no database was ever created. A
write fails with the engine's `LimboError::ReadOnly`, which `read_only_message`
words as "the database is open for reading only".

Requires the pinned toolchain and `wasm-tools`, because component encoding is not stable across
versions and the build is meant to be reproducible:

```console
rustup toolchain install 1.98.1 --profile minimal
cargo install wasm-tools --version 1.264.0 --locked
../provider-workflows/build.sh
```

`../provider-workflows/build.sh` is the shared build every Dekopon provider uses
([`dekopon-agents/provider-workflows`](https://github.com/dekopon-agents/provider-workflows)). It
pins `rustc` and `wasm-tools` exactly, normalizes `-Cmetadata`, remaps the source root,
`CARGO_HOME`, and the sysroot out of the output, builds with `-Ccodegen-units=1`, and then fails if
any local path survived into the component. The size options (fat LTO, `opt-level = "z"`, stripped
symbols) come from `[profile.release]` in `Cargo.toml`. It keeps the `dekopon-provider-repro-v1`
metadata domain the in-tree build used, so a component built here is byte-identical to the one
dekopon used to ship.

Native checks must not see `rustflags`; the wasm ones must:

```console
cargo fmt --check
cargo clippy --all-targets --locked -- -D warnings
RUSTFLAGS="$(cat rustflags)" cargo check --locked --target wasm32-unknown-unknown
```

The cfg in [`rustflags`](rustflags) cannot be declared in `Cargo.toml`, and a local
`.cargo/config.toml` would be ignored during the real build — `../provider-workflows/build.sh` sets
`CARGO_ENCODED_RUSTFLAGS`, which outranks `target.<triple>.rustflags` entirely. Without it
`getrandom 0.4` stops the compile with its `wasm_js` error. `../provider-workflows/build.sh` and CI
both read that one file, so they cannot skew.

Verify the import surface:

```console
wasm-tools component wit turso-sql-provider.wasm
```

`cc` cannot be gated out of the dependency graph and no check should try. It is an ungated
`[build-dependencies]` of `aegis`, so no downstream feature reaches it, and it is in `Cargo.lock`
regardless via `loom`, `shuttle`, and `iana-time-zone-haiku` because the lockfile is target- and
`cfg`-agnostic. Both a `cargo tree -i cc` gate and a lockfile grep fail forever.

Gate the artifact instead. With `pure-rust` selected, aegis's build script returns before it
invokes `cc::Build`, so no C ever enters the module — and that is directly observable in a build
that keeps the producers section, which the release profile's `strip = "symbols"` removes:

```console
CARGO_PROFILE_RELEASE_STRIP=none ../provider-workflows/build.sh /tmp/unstripped.wasm
wasm-tools metadata show /tmp/unstripped.wasm
```

Every `processed-by` row must be `rustc`, `wit-component`, or `wit-bindgen-rust`. A `clang` row
means the C aegis was linked in and the pure-rust cfg regressed. CI asserts this, along with the
absence of `wasm-bindgen`, `js-sys`, and `wasi` from the dependency graph, and that the only core
import is `dekopon:storage/durable-files@0.1.0`.

## Testing

Three suites, split by the component each one needs.

```console
cargo test --lib              # unit tests; no component required
../provider-workflows/build.sh
DEKOPON_PROVIDER_COMPONENT=$PWD/turso-sql-provider.wasm cargo test --test integration
cargo test --test read_only   # builds tests/component itself; needs wasm-tools
cargo bench                   # timings; not run in CI
```

The unit tests cover what is reachable natively: statement refusal, the SQL-to-JSON mapping, every
argv shape the `turso` word answers, and the manifest. That is all of it — every host import
expands to `unreachable!()` off `wasm32`, so `DekoponIo` and `DekoponFile` cannot be driven from a
native test at all.

Everything else is covered by running the real component against a real storage host, using
[`dekopon-provider-sdk-testkit`](https://docs.rs/dekopon-provider-sdk-testkit). It is a fake
*broker* — it mints authorization directly instead of consulting Cedar and a constraint catalog —
but the host below that is the deployment's, at the deployment's `StorageLimits`. So the zero-fill
and entropy-chunking paths are exercised under the same 256 KiB and 256-byte ceilings that make
them fragile, rather than against a mock that would have to restate them.

`tests/read_only.rs` covers `with_database_read_only`, which no shipped capability uses. Its
test-only component in `tests/component` writes a database, or is cut off before the checkpoint,
and then reads it under a `ReadOnly` storage grant.

The load-bearing one is `the_write_ahead_log_is_truncated_before_each_invocation_ends`. It writes
twenty times and then reads, which an un-truncated log cannot survive. If you are changing `exec`,
delete the `PRAGMA wal_checkpoint(TRUNCATE)` line and confirm that test goes red before trusting
it — a WAL regression is silent until the namespace is already unreadable.

## The fork is not optional, and it is coupled to this crate

[`dekopon-agents/turso`](https://github.com/dekopon-agents/turso) (branch `dekopon`) carries the
`wasm32-unknown-unknown` support this provider needs. The coupling runs both ways and is invisible
from either side alone:

- The fork **declares** `__dekopon_monotonic_time_ns` and `__dekopon_wall_time_ms` as
  `unsafe extern "Rust"` in `core/io/clock.rs`. The adapter package **defines** them in `io/src/lib.rs`. The fork
  does not link for wasm32 without `io/src/lib.rs` supplying both symbols.
- The fork flips the wasm32 `getrandom` backend to `custom`. This crate registers the custom backend
  for all three `getrandom` majors in the graph, in `src/component.rs`.

So the pinned `turso_core` rev and this crate's version move together. Bumping the fork without
checking `io/src/lib.rs` and `src/component.rs` produces a link error at best and a wrong clock at worst.

## Releases

Each tag publishes `turso-sql-provider.wasm` two ways:

- a **release asset** with a `.sha256` alongside it and a provenance attestation, verifiable with
  `gh attestation verify turso-sql-provider.wasm --repo dekopon-agents/dekopon-provider-turso-sql`;
- an **OCI artifact** at `ghcr.io/dekopon-agents/provider-turso-sql`, pullable by tag or digest.

The release workflow rebuilds the component a second time and byte-compares before publishing, so a
tag that ships is a tag that reproduced.

## License

MIT or Apache-2.0, at your option.
