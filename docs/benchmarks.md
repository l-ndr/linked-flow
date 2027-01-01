# Measuring LinkedFlow

Measure writes, search latency and disk allocation on the machine that will own the database. The Rust benchmarks call the embedded engine directly. They exclude HTTP, authentication and embedding inference. Record the CPU, memory, operating system, filesystem, storage device, Rust version and cache conditions with each run.

## Run the benchmarks

Use a release build. Put the temporary directory on the filesystem you intend to measure, check free space and run one at a time. Each creates a disposable store. They are in a crate of their own, `crates/bench`.

```sh
cargo run --release --locked -p linkedflow-bench --bin mixed -- 10 4 4 16 2 8192
cargo run --release --locked -p linkedflow-bench --bin mixed -- 10 4 4 16 2 8192 pack
cargo run --release --locked -p linkedflow-bench --bin ingest -- 4096 4 1 1 vectors
cargo run --release --locked -p linkedflow-bench --bin mixed -- 15 4 4 1 1 8192 pack
cargo run --release --locked -p linkedflow-bench --bin search -- 100000 vectors
cargo run --release --locked -p linkedflow-bench --bin scopes -- 10000
cargo run --release --locked -p linkedflow-bench --bin archive -- 5
cargo test --release --locked -p linkedflow --test pressure -- --ignored
```

- [Mixed traffic](../crates/bench/src/bin/mixed.rs) accepts seconds, writers, readers, events per append, appends per group and starting events. It checks read-after-ack visibility and persisted heads after reopen. Append `pack` to run one worker alongside clients. Each wake covers all writes since the previous scan. The worker also checks the seed data. `drain_seconds` measures work continuing after the last client finishes. The benchmark expects no eligible closed runs after reopen.
- [Ingest](../crates/bench/src/bin/ingest.rs) accepts events, producers, batch size and group size. Add `deferred` or `background` to include index catch-up measurements.
- [Search](../crates/bench/src/bin/search.rs) accepts an event count in multiples of 100. Add `vectors` for clustered synthetic vectors. Set `DIFFUSE=1` for a different distribution. Compare approximate top-ten overlap with exhaustive int8 results.
- [Scopes](../crates/bench/src/bin/scopes.rs) exercises selective lookups across many sessions. [Archive](../crates/bench/src/bin/archive.rs) counts object requests and bytes with the specified range latency in milliseconds.
- [Pressure](../crates/linkedflow/tests/pressure.rs) checks competing writes, retries, reader visibility and change replay. It has no wall-clock performance threshold.

## Replay OpenAssistant conversations

The [OpenAssistant OASST1 release on Hugging Face](https://huggingface.co/datasets/OpenAssistant/oasst1/tree/fdf72ae0827c1cda404aff25b6603abec9e3399b) supplies the April 2023 ready messages. The [dataset card](https://huggingface.co/datasets/OpenAssistant/oasst1) describes the source and license. All inputs, model files, temporary databases and scores stay in a private scratch directory outside the checkout. Do not commit its contents.

Run these commands from the repository root. Use Linux with GNU `/usr/bin/time`, Python 3.12, `uv`, Rust and a C toolchain. Set `TMPDIR` to an existing directory on the disk under test before creating the scratch directory. Keep several GiB free for the builds, inputs and store copies.

```sh
set -eu
work=$(mktemp -d "${TMPDIR:-/tmp}/lf-bench.XXXXXXXX")
export MODEL_DIR="$work/minilm"
uv run --python 3.12 embeddings/encoder.py --download
uv run --python 3.12 python -B crates/bench/oasst/prepare.py "$work/corpus"
```

The [preparation script](../crates/bench/oasst/prepare.py) checks the compressed export's SHA-256 and orders reachable, undeleted messages parent first. It selects 12,000 initial embeddings with a fixed seed. MiniLM encodes the first 160 characters of each message. Preparation writes one little-endian float32 matrix in message order. To run inference elsewhere, copy only `dataset.json`, `input.jsonl` and `matrix.f32` into the same scratch subdirectory on the benchmark machine. Reuse that exact matrix across builds. Hardware and inference libraries can change floating-point results.

Build the [replay driver](../crates/bench/src/bin/oasst.rs) and the CLI together. Use a fresh output path for each measurement.

```sh
cargo build --release --locked --bin lf --bin oasst --target-dir "$work/build"
runner=crates/bench/oasst/run.py
uv run --python 3.12 python -B "$runner" "$work/corpus" "$work/build/release" "$work/current.json" --repack
```

To compare builds, repeat the build and replay on the same machine with the same input directory, driver, toolchain and profile. Write a different output file and add `--reference "$work/current.json"`. The comparison rejects mismatched inputs or a change in the ordered hits.

The [runner](../crates/bench/oasst/run.py) verifies input hashes, creates a temporary store per run and removes it on exit. It refuses to overwrite a score file. Repeat with new output paths in reverse order to check for load and thermal effects. Run the mixed-traffic and pressure commands above separately. Remove the scratch directory when finished.

### Reading the local report

- **Ingestion** uses up to 64 single-event appends per durable group, one producer and a background packing worker. A first child continues a session and a sibling forks. The driver preserves source timestamps and uses synthetic organization and owner IDs. `load.events_per_second` includes creating sessions, parsing input, indexing, writing the initial vectors and draining the worker. `group_p95_ms` measures append groups only. Model inference is excluded.
- **Integrity** checks the expected event, root, fork and vector counts. After reopen it verifies the store and compares every 43rd leaf’s complete history with the original parent chain. After enrichment it checks every event has a vector and the change cursor stayed fixed.
- **Space** records closed file lengths and allocated blocks after ingestion, after forced compaction, and after completing and compacting the full vector index. Divide allocated bytes by the manifest's UTF-8 text bytes for the text ratio. Table page totals include unused space inside pages. Optional `--repack` measures a separate local copy after the main comparison.
- **Memory** uses peak RSS in KiB for each separate process, including the driver’s maps during load. File cache and encoder memory are outside that measurement. Do not sum peaks from different phases.
- **Search** issues 32 probes per mode, followed by three timed warm passes. It reports the first-pass median separately. Keyword, conjunction, phrase, exhaustive semantic, exhaustive hybrid, hybrid with a 1,024-candidate budget, organization and combined owner/organization queries request up to ten hits. It checks the ordered entity IDs across passes, against the reference and on the repacked copy. These checks measure stability on those probes. They do not establish semantic relevance or recall on other inputs.
- **Recency** is tested separately. The static replay uses a 0.01-day half-life so the age boost on historical data has expired. Run `cargo test --locked -p linkedflow --test indexing scoped_recency` for live timestamps, relevance ties and filtered hybrid ranking across compaction and reopen. Run `cargo test --locked -p linkedflow --test context` for client budgets, forks and gaps.
