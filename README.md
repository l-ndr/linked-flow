<h1><picture><source media="(prefers-color-scheme: dark)" srcset="docs/logo-dark.svg"><img src="docs/logo.svg" alt="LinkedFlow" height="64"></picture></h1>

[![crates.io](https://img.shields.io/crates/v/linkedflow)](https://crates.io/crates/linkedflow)
[![CI](https://github.com/l-ndr/linked-flow/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/l-ndr/linked-flow/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

LinkedFlow is an embedded Rust database for conversations. A session can hold a support chat, a meeting transcript, an agent run, or any other conversation you can tokenize. Append events, find a decision by phrase or embedding, and fork from the event that led to it. If a message arrives late, insert it between its neighbors. Existing forks keep their order and the surrounding events keep their search entries.

The [Rust package](crates/linkedflow) contains the library and two names for the same local command, `linkedflow` and `lf`. One process owns a database directory. Threads share the engine for concurrent reads and writes. The [HTTP server](docs/server.md), browser console, adapters and model inference run separately.

## Install

Use Rust 1.98 or newer and a C toolchain, with Cargo’s binary directory on your `PATH`. Linux and macOS are tested. Windows is untested.

```sh
cargo install --locked linkedflow
lf --version
linkedflow --help
```

If another program already uses `lf`, add `--bin linkedflow` to the install command. For the latest `main`, use `cargo install --locked --git https://github.com/l-ndr/linked-flow linkedflow`. From a checkout, use `cargo install --locked --path crates/linkedflow`, or try the command without installing it: `cargo run --locked --release -p linkedflow --bin lf -- --help`. [Releasing](docs/releasing.md#user-installation) covers the other ways to install.

## Try a session

After installing the CLI, run this example from any directory. It creates a disposable store and needs no server, model or credentials.

```sh
db="$(mktemp -d)/work.lfdb"
lf "$db" init
sid=$(lf "$db" new "Investigate duplicate requests")
head=$(lf "$db" append "$sid" <<'JSON'
{"kind":"user","body":"Why did the retry send duplicate requests?","meta":{"project":"demo"}}
{"kind":"assistant","body":"Should we retry with the same request ID?","state":"waiting"}
JSON
)
lf "$db" ls waiting
lf "$db" search '"duplicate requests"'
lf "$db" show "$sid"
lf "$db" context "$sid" 8192

branch=$(lf "$db" fork "$head" "Try another approach")
echo '{"kind":"assistant","body":"Reuse the request ID.","state":"done"}' | lf "$db" append "$branch"
lf "$db" changes 0
lf "$db" verify
```

The final check should report `{"verified":3}`. The fork shares the first two messages and adds one reply. To keep your work, choose a new path on persistent storage for `db` instead of using the temporary directory.

`append` takes one JSON event per line and prints a head UUID for each committed batch. The sample fits in one batch. A checkout has more [sample events](docs/events.jsonl) to feed it: `lf "$db" append "$sid" < docs/events.jsonl`. Earlier batches stay committed if a later line fails. For retries, assign stable event IDs and use `batch` with an explicit `expectedHead`.

`context` returns the newest messages that fit the requested budget, in conversation order. The default is 400,000 tokens. Clients can raise or lower the budget per request. Supply a positive integer `meta.tokenCount` per event for your tokenizer. See [context windows](docs/engine.md#context-windows) for estimates and safety limits.

`fork` accepts any entity UUID and includes that event in the new branch. The short form uses the event's original context. To fork from a corrected or shared occurrence, supply the session, revision and depth to `create`. See [Editing and filtering sessions](docs/revisions.md) for complete examples.

## Find events

`search` matches words and quoted phrases. `query` accepts JSON filters and optional vectors. This query restricts the search to the `project` field on the sample's first event.

```sh
echo '{"q":"retry","filters":{"project":"demo"},"limit":5}' | lf "$db" query
```

Results include ranked entities and sessions. The recency bonus halves every 14 days by default. Session lists can show up to ten recent summaries per session. Older events remain searchable. Use `lf "$db" get ENTITY_UUID` for the full body when a preview is empty.

For semantic or hybrid search, supply 384-dimensional embeddings from a consistent model. Omitting `vectorCandidates` scores all eligible stored vectors. A candidate budget trades recall for speed. Measure the tradeoff on your own corpus using the [benchmark guide](docs/benchmarks.md).

The CLI defaults to the MiniLM model identifier. `init MODEL_ID` selects another model. The optional encoder below needs a source checkout, `uv` and the repository-local release binary. The first encoder command downloads Python dependencies and verified model assets. The second fills missing embeddings and searches locally over pipes.

```sh
cargo build --release --locked -p linkedflow --bin linkedflow
uv run --python 3.12 embeddings/encoder.py --download
uv run --offline --python 3.12 embeddings/encoder.py --local "$db" "how do we prevent duplicate payments?"
```

## Embed in Rust

Run `cargo add linkedflow` in your application’s directory.

```rust
use linkedflow::{Engine, Search};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let db = Engine::open_existing("work.lfdb")?;
    let hits = db.search(&Search { q: "retry".into(), ..Default::default() })?;
    println!("{hits}");
    Ok(())
}
```

Use `Engine::open_existing` for a CLI-created store. It reads the stored model ID and fails on a missing catalog.

Share the handle with `Arc<Engine>`. Concurrent calls can share a durable commit. Check each result returned by `write_group`. For bulk ingestion, `write_group_deferred` can queue body terms. The caller drives indexing with `index_pending` or `flush_text_index`. Call `compact_postings` from a [background worker](docs/engine.md#background-packing) to compress and merge closed keyword trees. The server does this automatically. See the [engine guide](docs/engine.md) for visibility and durability.

## Protect and move a database

Keep the directory private. Transcripts, previews, metadata and indexes can disclose sensitive information. Organization and owner filters select results. Your application enforces authorization. See [Security](SECURITY.md).

**Back up a store before opening it with a different build.** If `stats` reports `upgrade_available: true` or opening requires conversion, run `lf COPY.lfdb upgrade` on a stopped copy. Use `space` to inspect disk usage and `maintain` to pack keyword trees and reclaim unused pages offline. To combine small transcript frames in a new local copy, use `lf SOURCE.lfdb repack NEW.lfdb`. The copy gets a new UUID. Follow [Operations and recovery](docs/operations.md#catalog-maintenance-and-rollback) for the procedure and rollback steps.

For a fully local store, close other handles and choose new destinations for the snapshot and restore. Budget time for a full verification pass before the snapshot is written. In this example the restore limits are 10 GiB of unpacked files and 100 segments.

```sh
lf "$db" backup workspace.lfpack
lf restored.lfdb restore workspace.lfpack 10737418240 100
lf restored.lfdb verify
```

## Explore the project

| Goal | Guide |
| --- | --- |
| Preview or publish linkedflow.dev | [Home page](docs/index.html) and [deployment guide](docs/website.md) |
| Try a repair and change search filters | Open [the interactive tour](docs/tour.html) locally |
| Import Codex and Claude Code sessions | [Local mirror](docs/mirror.md) |
| Serve multiple clients or follow live changes | [Server and HTTP API](docs/server.md) |
| Place independent workspaces and archive bodies | [Cloud deployment](docs/cloud.md) |
| Edit sessions, pin revisions and filter | [Editing and filtering sessions](docs/revisions.md) |
| Understand storage, search and the catalog | [Engine guide](docs/engine.md) |
| Back up, restore and recover | [Operations and recovery](docs/operations.md) |
| Measure it on your own hardware | [Benchmarks](docs/benchmarks.md) |

## Contribute

[CONTRIBUTING.md](CONTRIBUTING.md) says how to build, test and send a change, and [AGENTS.md](AGENTS.md) has the layout and the rules for people and coding agents alike. Report a security problem privately, as [SECURITY.md](SECURITY.md) says.

The optional Node tools use Node 22.18+ and `npm ci`.

[MIT license](LICENSE)
