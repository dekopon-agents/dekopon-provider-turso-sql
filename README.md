# SQL notes for Dekopon

Gives a [Dekopon](https://github.com/dekopon-agents/dekopon) agent a database that outlasts the chat, and
one command, `turso`, that runs SQL on it. It keeps three kinds apart, and you permit each by itself:

- `turso`: notes about the person the agent is talking to
- `turso --channel`: notes that belong to a channel
- `turso --team`: notes the whole team shares, from any chat but a channel set up for its own notes

It speaks SQLite's SQL through [Turso](https://github.com/tursodatabase/turso), a rewrite of SQLite in
Rust. It needs no account and makes no network call.

## Try it offline

You need Python 3.11 or newer and
[`dekopon-brokerd` 0.226.0 or later on your path](https://github.com/dekopon-agents/dekopon#install).

```sh
git clone --depth 1 https://github.com/dekopon-agents/dekopon-provider-turso-sql
cd dekopon-provider-turso-sql
base=https://github.com/dekopon-agents/dekopon-provider-turso-sql/releases/latest/download
curl -fsSLO "$base/turso-sql-provider.wasm"
curl -fsSLO "$base/turso-sql-provider.wasm.sha256"
chmod go-w turso-sql-provider.wasm
shasum -a 256 -c turso-sql-provider.wasm.sha256
python3 examples/notes/try.py
```

Pretend people in pretend chats write and read notes of all three kinds, and are refused where they
should be. Each line shows who asked, where, what, and the answer.

## Install

These steps add personal notes to Dekopon 0.226.0 or later. Work in the directory `render.py` made for
the [starter](https://github.com/dekopon-agents/dekopon#try-it), or in your own broker's config directory.
The starter runs both daemons as you, so anything else you run can read or change the notes. For real
ones, [give the broker a user of its own](https://github.com/dekopon-agents/dekopon/blob/main/docs/security-model.md#current-local-process-boundary).
For channel and team notes too, copy the grants from [examples/notes](examples/notes). In either case,
use your own gateway, agent and people. A channel with notes is a principal too, `room` there, and needs
its own permits.

1. Install **by file** for the starter. Its `cli-probe` has no published image.

   ```sh
   cd providers
   base=https://github.com/dekopon-agents/dekopon-provider-turso-sql/releases/latest/download
   curl -fsSLO "$base/turso-sql-provider.wasm"
   curl -fsSLO "$base/turso-sql-provider.wasm.sha256"
   chmod go-w turso-sql-provider.wasm
   shasum -a 256 -c turso-sql-provider.wasm.sha256
   cd ..
   ```

   Add the file to the `providers:` list in `broker.yaml`.

   ```yaml
     - providers/turso-sql-provider.wasm
   ```

   If all your broker's plugins come from a registry, you can instead
   [install](https://dekopon-agents.github.io/providers/ship/#install)
   `ghcr.io/dekopon-agents/provider-turso-sql` **by digest** in your full `providers.yaml`.
   In `broker.yaml`, replace the `providers:` list with
   `providerSet: {lockPath: providers.lock.yaml, storePath: store}`.

2. For either install, add this under `capabilities:` in `broker.yaml`. Even reads need `read-write`.

   ```yaml
     turso:
       constraints: {timeoutMs: 30000}
       capabilities:
         turso.exec:
           constraints:
             storage: {interface: durable-files, access: read-write, scope: instance, namespace: turso}
   ```

   If the file has no `storage:` yet, add this at the end, against the left margin. It says where the
   broker keeps the notes.

   ```yaml
   storage:
     rootPath: storage
     maxRootBytes: 2147483648
     maxNamespaceBytes: 67108864
     maxFileBytes: 16777216
     maxOpenHandles: 256
   ```

   Changing `rootPath`, `scope`, `namespace` or the agent name can leave notes on disk where the new setup
   won’t find them. Renaming a person’s principal affects their personal notes. Renaming the chat transport
   affects channel notes only.

3. Add this to `policies.cedar`. It lets `alice` use the command through the agent `starter`, in direct
   messages only, because in a channel everybody would read the answer.

   ```cedar
   @id("starter-turso")
   permit(principal == Dekopon::Principal::"alice",
          action == Dekopon::Action::"turso.exec",
          resource == Dekopon::Provider::"turso")
   when { context has via && context.via == "dekopon-gatewayd"
        && context has agent && context.agent == "starter"
        && context has conversation && context.conversation.kind == "directMessage" };
   ```

4. In `catalog.yaml`, update the agent's `instructions` to say it can also run `turso`, starting with
   `turso --help`. The starter says twice that it has only one command. Change both.

5. **By file**, run `dekopon-brokerd check broker.yaml`.

   **By digest**, use a private check directory separate from the live store.

   ```sh
   dekopon-brokerd check broker.yaml --provider-set providers.yaml --store ./provider-check
   ```

   Before starting a managed broker, use `dekopon-brokerd provider sync` for its live lock and store.

   For the starter, run both daemons as `render.py` shows and ask.

   ```sh
   dekopon-gatewayd fauxlack post --from alice --in dalice 'Remember that I take my coffee black.'
   ```

## What it leaves open

- Everybody permitted to use team notes can read, change and delete all of them, and an answer can show
  one to anybody in the chat. An agent in several workspaces has one set for all of them. Keep private facts
  out.
- Outside `BEGIN` and `COMMIT` each statement is saved as it runs. Inside them, one that printed its answer
  can still be undone when a later one fails. Look at what was saved before you send any again.
- Hundreds of single inserts in one call can fill the log, and a full database can then refuse even a
  `SELECT`. Put them between `BEGIN` and `COMMIT`.
- There is no full-text search and no `VACUUM`. Two things fail without saying so:
  `datetime('now', 'localtime')` answers in UTC, and `PRAGMA journal_mode = DELETE` leaves the log on.

## Its storage layer

`dekopon-turso-sql-io`, in `io/`, is the part that runs Turso on a Dekopon broker's files. Another plugin
can keep a database of its own with it, as
[memory](https://github.com/dekopon-agents/dekopon-provider-memory) and
[python](https://github.com/dekopon-agents/dekopon-provider-python) do.

## Licence

[MIT](LICENSE-MIT) or [Apache 2.0](LICENSE-APACHE), as you choose.

Report a security hole [privately, in the main repository](https://github.com/dekopon-agents/dekopon/security/advisories/new),
not in a public issue.
