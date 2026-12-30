# Changelog

## [0.16.0] - 2026-12-30

- Keep the Turso SQL starter on Wasm files and show how to check digest installs (#42)

## [0.15.0] - 2026-12-30

- Make the README a quick start for SQL notes (#41)

## [0.14.0] - 2026-12-29

- Share Dekopon SDK 0.226.0 across Turso and its storage adapter (#40)

## [0.13.0] - 2026-12-29

- Show how Turso personal, channel and team notes select their stores (#39)

## [0.12.0] - 2026-12-29

- Warn against replaying committed Turso statements when closing fails (#38)

## [0.11.0] - 2026-12-28

- Propagate Turso fixture failures and stop invalid exec benchmarks (#37)

## [0.10.0] - 2026-12-27

- Return a storage error when the Turso adapter has no binding (#36)

## [0.9.0] - 2026-12-26

- feat: name the columns, drop storage counters, and keep output whole on errors (#30)
- feat: open a database for reading only in dekopon-turso-sql-io (#31)
- feat!: build on the dekopon 0.133.0 SDK and import durable-files@0.2.0 (#33)
- fix: say when a failed statement's transaction was rolled back (#34)
- Clarify which Turso writes survive a failed batch (#35)
- Release from main, without a pull request (#32)

## [0.8.0] - 2026-12-22

### Added

- `turso --channel` and `turso --team` propose `turso.channel-exec` and `turso.team-exec`, so a deployment can grant shared notes separately. Plain `turso` still proposes `turso.exec`, and neither new capability works without its own storage constraints and permit.

### Changed

- `turso --help` says what a note is for, who can read it back, what to keep out of it, and gives runnable examples.

## [0.7.3] - 2026-12-15

- Release builds are size-optimized: the component is about a third smaller, with no behavior change.

## [0.7.2] - 2026-12-08

### Fixed

- turso refuses a second statement after a semicolon instead of silently running only the first.
- A turso call that ends inside BEGIN is rolled back and checkpointed, so earlier commits in that call no longer strand the write-ahead log and lock the database.
- serde_json 1.0.157 clears RUSTSEC-2026-0649, RUSTSEC-2026-0650 and RUSTSEC-2026-0659.

## [0.7.1] - 2026-12-06

- Update the SDK and test harness to Dekopon 0.106.0 and patched Wasmtime.

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [0.7.0] - 2026-10-15

### Changed

- Turso SQL builds on the Dekopon 0.33.0 SDK. Its durable-files adapter is reusable by another
  provider, which links it by git rev.
- The durable-files adapter moved from the provider crate to the rlib-only `dekopon-turso-sql-io`
  package in `io/`; components that reuse it depend on that package by git rev.

## [0.6.0] - 2026-10-03

### Changed

- Migrate `turso.exec` to the Dekopon 0.31.0 provider SDK and stdio streaming contract, with
  authorized piped SQL read at invocation and durable-files storage retained. Checkpoint the WAL
  even when the output consumer closes early.

## [0.5.0] - 2026-09-27

### Removed

- The lock-ladder walk: `lock_file`/`unlock_file` no longer call the host, so the component stops
  importing `file.lock`/`file.unlock`, which the `dekopon:storage@0.1.1` broker no longer links.
  **Breaking:** `turso.exec` output drops the always-zero `hostCalls.lock` and `hostCalls.unlock`.

## [0.4.0] - 2026-09-20

### Changed

- Move to provider SDK 0.18.0; no caller-facing behavior changes.
