# AGENTS.md

The guide for coding agents, and for people. `CLAUDE.md` and `GEMINI.md` only import this
file, so change it here.

LinkedFlow is an embedded Rust database for conversations. Append events, search them by
phrase or embedding, fork from any event, and insert one that arrived late without
disturbing the forks. One process owns a database directory. `README.md` is the user's
view, `docs/` says how it works.

## Where things are

| Folder | What is in it |
| --- | --- |
| `crates/linkedflow/` | **The database**: a library and its command, `linkedflow` or `lf`. The only crate that is published. |
| `crates/server/` | An HTTP server over one store, with an optional S3 archive (the `s3` feature). |
| `crates/mirror/` | `linkedflow-mirror`, the helper through which the mirror writes to a store. |
| `crates/bench/` | The benchmarks, a program each (`docs/benchmarks.md`). |
| `tools/client/` | Node client and command line of the server (`npm run db`), and the workspace routes. |
| `tools/console/` | The browser console: its local proxy (`server.ts`) and the page, which has no build step. |
| `tools/adapters/` | Claude Code and Codex transcripts in and out (`npm run local`), and the mirror that follows them (`npm run mirror`). |
| `tools/test/` | Unit tests. `smoke/` runs the real programs. |
| `embeddings/` | The optional MiniLM encoder, run with `uv`. |
| `docs/` | The guides, listed in `README.md`; the site linkedflow.dev (`index.html`, `assets/`) with its offline tour (`tour.html`), sample events and the logo. |
| `scripts/` | `package-site.sh`, which picks the files that the site publishes. |

Dependencies point one way: `server`, `mirror` and `bench` use the public API of
`linkedflow`, and `tools` uses the programs and the HTTP API. The database knows none of them.

In `crates/linkedflow/src/`, by what you want to change:

| To change | Start in |
| --- | --- |
| A command of `lf`, or its help (`HELP`) | `main.rs` (`bin/lf.rs` includes it) |
| A request, a stored record or a limit | `model.rs` |
| Opening a store, its options, the commit | `engine.rs`, then `storage/group.rs` (many callers share one commit) |
| What a read returns | `read.rs` |
| The tables, the format, the archive of old segments | `storage.rs` |
| Upgrading, compacting or repacking a store | `storage/migrate.rs`, `storage/maintenance.rs`, `storage/repack.rs` |
| How event bodies are stored and backed up | `storage/log.rs`, `storage/snapshot.rs` |
| Creating, forking, appending, inserting | `session.rs` |
| The order of a session and its revisions | `session/order.rs` |
| Metadata, owner and organization, session lists | `session/metadata.rs`, `session/preview.rs` |
| Ranking and keyword search | `search.rs`, `search/postings.rs`, `search/postings/packed.rs` (sealed trees), `search/indexing.rs` (deferred) |
| Filters | `search/filter.rs` |
| Vector search | `search/vector.rs`, `search/vector/` (the code for each CPU) |

`lib.rs` only says what is public. A new file goes in the folder of its part, `storage/`,
`session/` or `search/`. A test that needs private parts of one file sits in that file, one that
needs several is in `tests.rs`, and one of the public API is in `crates/linkedflow/tests/`.

In `crates/server/src/`: routes and admission in `main.rs`, tokens and body limits in
`transport.rs`, connections and shutdown in `listen.rs`.

Each file starts with a comment on what it does and why. Read it before the code.

## Check a change

You need Rust 1.98+ with a C toolchain, and Node 22.18+ for `tools/`. Run everything from
the top folder.

| You changed | Run |
| --- | --- |
| Rust | `cargo fmt --all -- --check`<br>`cargo clippy --locked --workspace --all-features --all-targets -- -D warnings`<br>`cargo test --locked --workspace --all-features` |
| `tools/` | `npm ci`, then `npm run check` (types and format) and `npm test` |
| Documents only | Nothing. Check that links and commands work. |

- One test: `cargo test --locked -p linkedflow --test storage cold_cache`. Format `tools/`
  with `npx prettier --write tools`.
- CI runs the same checks in one Linux job. It does not run the smoke tests, so run those
  your change touches and name them in the pull request. They need
  `cargo build --release --locked --workspace --all-features` first.

| Smoke test | Covers | Also needs |
| --- | --- | --- |
| `npm run test:mirror` | `crates/mirror`, `tools/adapters` | |
| `npm run test:cloud` | The server, its archive, workspace routes | |
| `npm run test:tour` | `docs/tour.html` | Chrome |
| `npm run test:local` | `tools/adapters`, backup, the encoder | `uv` and the model |
| `npm run test:engine` | The server, the client, the console | Chrome, and the encoder running |

Get the model with `uv run --python 3.12 embeddings/encoder.py --download`, and start the
encoder with `uv run --python 3.12 embeddings/encoder.py`.

## Rules that protect data

- **Event bodies never change.** A correction is an insert or a metadata patch, with a new
  revision. Nothing rewrites a committed frame.
- **The catalog format is a promise.** A released version's store must still open. Keep the
  field order of every Postcard record. A change to the catalog layout raises `FORMAT` in
  `storage.rs` and comes with a test opening an existing store. Validate the full manifest
  byte before decoding it. Never reuse a tag for a different layout.
- **A failed commit blocks the writer** until the store is opened again. Every write goes
  through `Writer::commit`.

## Security

Sessions hold whatever agents and tools printed: keys, tokens, private code. Treat every
store, backup and transcript as secret. `SECURITY.md` has the trust boundaries.

- Never commit secrets, real transcripts, emails, machine names or database files. Fixtures
  are made up. Build fake tokens at runtime (`'ghp_' + 'aB12'.repeat(9)`), or secret scanners
  flag them.
- Don't read the user's transcripts or sign-in files (`~/.claude*`, `~/.codex*`) unless asked.
  Tests make their own data in a temporary directory.
- Everything the adapters import is redacted first (`clean` in `tools/adapters/foundry.ts`,
  `redact` in `mirror.mjs`). Add no import that skips it. The database stores what it is given.
- Secrets never go on a command line, and transcript text goes to child processes on stdin.
- Stores and backups are readable by their owner only (`private_file`, `private_dir`). A
  restore uses no path from its input and checks its size limits before it writes.
- The server checks the token, in constant time, before it reads or unpacks a body.
- Plain HTTP goes to loopback only (`serverUrl` in `tools/client/client.ts`).

## Style

- **One job, one name.** Look for the command, method or route that does it already. A rename
  removes the old name everywhere, with no alias.
- **No duplication.** What two places need is written once, next to the first of them.
- **Write what is true now.** Documents and comments say nothing of how it was before or what
  changed: that goes in the pull request.
- **Comments say why**, in plain sentences, above code that isn't obvious.
- **Few dependencies, few settings.** A new package needs a strong reason, given in the pull
  request. Choose what is right for nearly everyone and leave out the flag.
- **Messages say what to do next**, in plain words. The command prints JSON or one value a line.
- When behaviour, a command or a route changes, update `HELP`, `README.md` (short, for a new
  user) and the guide in `docs/` with it.

## Pull requests

One change each. Say what changed and how you tested it. Run the checks on your machine
first and push once. Leave out `target/`, `node_modules/`, `data/` and anything from a real
agent folder.
