# Mirror Codex and Claude Code locally

The [mirror](../tools/adapters/mirror.mjs) imports existing transcripts into one local database and follows new events. It reads source logs without changing them. It can run alongside `sf` without connecting to the daemon, changing hooks, sending input or uploading sessions. It uses Session Foundry’s parsers and local redactor.

## Setup

Run from the repository with Node 22.18+, a working native redactor for your platform and the [Rust build prerequisites](../README.md#install). The adapter invokes `target/release/linkedflow` and `target/release/linkedflow-mirror` from this checkout. Installing the CLI alone does not provide `linkedflow-mirror`.

```sh
npm ci
cargo build --release --locked -p linkedflow -p linkedflow-mirror
npm run -s mirror -- discover
```

`discover` reports file counts and bytes. Check the inputs before starting an import.

| Input | Session identity |
| --- | --- |
| `$CODEX_HOME/sessions` and `$CODEX_HOME/archived_sessions` | One session per `rollout-*.jsonl` filename across both directories. The default home is `~/.codex`. |
| `$CLAUDE_CONFIG_DIR/projects/*/*.jsonl` | One session per project-relative transcript. The default home is `~/.claude`. |
| `$CLAUDE_CONFIG_DIR/projects/*/SESSION/subagents/*.jsonl` | One session per subagent log. Metadata includes the parent reference in `parentSession`. |

The default destination is `~/.local/share/linkedflow/mirror`. Set `LF_MIRROR_HOME` consistently on every command to use a different private directory. Before changing the build, stop the watcher and back up the entire directory, including `sessions.lfdb`, `offsets.sqlite` and any SQLite side files. See [catalog maintenance](operations.md#catalog-maintenance-and-rollback).

**Treat the mirror as sensitive.** The database, checkpoints, terminal output and backups can contain private information. The mirror applies the native redactor before splitting messages. When a turn changes working directory, the redactor uses that directory’s local patterns for subsequent events. Redaction can miss secrets, especially when a source working directory is unavailable. Use encrypted storage. LinkedFlow itself does not encrypt the data.

For a single file, the `local import` and [`db import`](server.md#try-it) commands use the native parser’s conversation history. Before writing, they scan for malformed complete records and apply redaction for each recorded project directory. Direct imports allow up to 16 directories because each requires a full redaction pass. They reread the file on each change in follow mode. Use the incremental mirror for larger transcripts or more directories.

## Import and follow

For keyword search, choose a single import or a foreground watcher. Both process existing transcripts first. Stop the watcher with Ctrl+C.

```sh
npm run -s mirror -- once
npm run -s mirror -- watch
```

For semantic and hybrid search, install `uv` and provision the pinned MiniLM model and Python dependencies once from the repository root. The offline worker expects the default `data/minilm` location and the same user’s `uv` cache.

```sh
uv run --python 3.12 embeddings/encoder.py --download
npm run -s mirror -- watch --embeddings
```

Use `once --embeddings` to finish a single import and drain the embedding queue, or run `npm run -s mirror -- index` separately. Run only one importer per destination. Each nonempty write group also attempts to [pack one closed keyword tree](engine.md#background-packing). To clear a backlog, stop the watcher and run [offline maintenance](operations.md#disk-management) on its database.

### macOS background job

For a low-priority job in the current GUI login, stop any foreground watcher and run the following. Omit `--embeddings` for keyword-only ingestion.

```sh
npm run -s mirror -- start --embeddings
npm run -s mirror -- status
npm run -s mirror -- stats
```

The job label is derived from the mirror directory. Keep the checkout, release binaries and Node installation in place while the job is loaded. At the next login, run `start` again. Use `npm run -s mirror -- stop` to unload this job while preserving its data. Stop it before rebuilding, changing modes or starting another importer. If `stop` times out, allow the database operation to finish and retry.

`status` reads checkpoints. Check `lastScan`, source errors and `indexError`. On macOS, `service.ready` indicates that the managed watcher completed its initial scan. A ready watcher can still have failed inputs or pending embeddings. `stats` opens the database. Check `pending_embeddings` after bursts of activity. While indexing is disabled that queue can grow.

## Search and inspect

```sh
npm run -s mirror -- ls --main
npm run -s mirror -- search --codex '"duplicate requests"'
npm run -s mirror -- search --claude --main "database"
npm run -s mirror -- semantic --subagents "debugging the failing test"
npm run -s mirror -- hybrid --main "how did we fix retries"
npm run -s mirror -- page SESSION_UUID 0 10
npm run -s mirror -- get ENTITY_UUID
npm run -s mirror -- show SESSION_UUID
```

`ls` lists up to 20 recent sessions. Combine one agent flag (`--codex` or `--claude`) with `--main` or `--subagents` on lists and searches. Claude includes its subagents by default. Search returns ranked JSON. Use `entities[].session_id` or `sessions[].id` for history and `entities[].id` for one event. `page` takes a skip count and a limit up to 100. `show` streams a revision-pinned history as JSONL.

## Data and recovery

- **Store identity.** The mirror pins the database UUID from `offsets.sqlite` on each open. Imports and embedding updates check that the database revision is at least the one recorded with the offsets. A different store or an older revision stops ingestion. Stop the watcher, restore the matching database and checkpoints together and run `npm run -s mirror -- verify`. A forked copy with the same UUID and an equal or higher revision can still have different data. Keep one writer and one consistent backup set.
- **Representation.** The adapter saves supported conversation and tool events in file order with `agent`, `nativeId` and `subagent` metadata. For `nativeId` and `parentSession` it keeps native UUIDs and hexadecimal agent IDs and hashes unrecognized names to avoid indexing arbitrary filenames. Native branch topology, raw telemetry and binary attachments are outside the mirror. A file with no supported events can produce an empty session. Keep mirrored sessions append-only and use a [fork](revisions.md) for experiments.
- **Large events.** The mirror and the `local import` and `db import` adapters split normalized events over 240,000 serialized bytes into ordered `transcript_part` fragments. An individual normalized event can be at most 12 MiB. The mirror’s helper limit also includes request overhead. Concatenate the fragments’ `body.text` values and parse JSON to recover the redacted event. The `local export` and `db export` adapters reassemble consecutive fragments before applying Session Foundry’s portable history limits. A fork ending partway through an event cannot be exported. Fork at the final fragment or the preceding complete event.
- **Latency.** The watcher coalesces notifications for 100 ms, checks up to 64 recent paths every 1.5 seconds and reconciles all roots about once a minute. Workload and filesystem behavior can add delay. A record must end with a newline.
- **Replay.** Source tags, deterministic event IDs and checkpoints let the importer retry interrupted batches. The adapter retries a timed-out helper call once. For changed files the importer checks length, inode and fingerprints of the first and last 8 KiB of the accepted prefix. Edits in the middle can go undetected. Deleting a source keeps its database history.
- **Blocked files.** Truncation, invalid complete JSON, a line over 32 MiB, a normalized request over the 12 MiB helper limit or a conflicting head can block an input. Other files continue. Stop the watcher and run `npm run -s mirror -- verify` to check the store. Preserve the original directory and use a fresh `LF_MIRROR_HOME` for a clean rebuild.
- **Embeddings.** The worker takes up to 96 queued message texts, groups similar lengths into batches of eight and commits vectors by ID. MiniLM sees at most 4,096 characters and 256 tokens per input. Tool payloads and split fragments remain keyword-searchable. The watcher releases the store during inference and keeps the encoder warm for 30 seconds after a burst. Semantic and hybrid query commands each start a fresh encoder. Missing model assets cause an indexing error while keyword ingestion continues.

Run `npm run test:mirror` after the release build for a local test using temporary transcripts.
