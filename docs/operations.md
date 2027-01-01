# Operating LinkedFlow

A store has one process holding an exclusive lock on a persistent directory. Share an engine handle between threads or use the [Rust server](server.md) for multiple clients. Stop the server and any mirror before opening that directory with `lf` or `linkedflow`. Both names run the same local CLI.

The application enforces user and organization permissions. Filters select data within a store. Both server tokens can read every transcript. Protect the catalog, local segments, archives and backups together. Search terms, embeddings and previews can contain sensitive information.

## Provisioning a server

1. Build the native server with `cargo build --locked --release --workspace --all-features` or use Compose below. Give the writer a private volume with local locking and durable sync. Allow space for the catalog, hot segments, archive backlog and temporary copy-on-write pages. The container runs as UID and GID 10001.
2. Set a random `LF_TOKEN` for writers. Optionally set a distinct `LF_READ_TOKEN` for readers. Each token must contain 32–512 printable, non-whitespace ASCII bytes. Keep secrets out of Git, logs and browser code. Rotate tokens by updating clients and restarting the service. Use an HTTPS proxy with streaming support, and with connection limits for each client, for remote access. The server itself holds at most 768 connections and closes one that sends no complete request head within 75 seconds. Keep the idle timeout of the proxy below that.
3. Choose `LF_EMBED_MODEL` before creating the store. Use the same model for supplied vectors and queries. The native server defaults to `external-384`. Compose and the local CLI default to `sentence-transformers/all-MiniLM-L6-v2`. A model ID alone does not enable inference.
4. Initialize or restore the store once. Use `LF_REQUIRE_EXISTING=true` thereafter so startup fails when the catalog is missing. For [workspace routing](cloud.md), pin the store UUID with `LF_EXPECTED_STORE_ID`.

For a **new** Compose volume, supply the tokens in the environment or a private `.env` file. Use the same project name, volume path, model and strict startup setting on every deployment. The example uses MiniLM. To supply a different model, export its ID as `LF_EMBED_MODEL` in the shell first. The local `lf` command takes the model ID as an argument.

```sh
export LF_VOLUME_PATH=/store/work.lfdb LF_REQUIRE_EXISTING=true
export LF_EMBED_MODEL="${LF_EMBED_MODEL:-sentence-transformers/all-MiniLM-L6-v2}"
docker compose build engine
docker compose run --rm --no-deps --entrypoint lf engine "$LF_VOLUME_PATH" init "$LF_EMBED_MODEL"
docker compose up -d --wait
docker compose exec engine linkedflow-server ready
```

To enable automatic embeddings, start with `docker compose -f compose.yaml -f compose.encoder.yaml up -d --build --wait`. The encoder image downloads the model at build time. Keep its plaintext HTTP endpoint private.

For S3 offload set `LF_BUCKET` and the region. Compose maps `LF_AWS_REGION`, `LF_AWS_ACCESS_KEY_ID`, `LF_AWS_SECRET_ACCESS_KEY` and `LF_AWS_SESSION_TOKEN` to the native `AWS_*` variables. For workload identity, leave all three credential fields empty and make sure the container can reach its identity provider. The supplied Compose file does not pass web identity or container role variables. Use a deployment override for provider-specific environment variables and token mounts. Static credentials require both keys. Supply a session token for temporary credentials. The native server also supports a separate directory archive via `LF_ARCHIVE_DIR`. Choose one archive backend.

## Monitoring

| Signal | Action |
| --- | --- |
| `GET /health` and `GET /ready` | Both probes are public. Health checks process liveness. Readiness returns 503 during drain or after a detected writer failure. The container probe requires a numeric address and port in `LF_LISTEN`. |
| Authenticated `GET /stats` | Compare store UUID, catalog version, upgrade status, model and revision against the deployment record. Check disk space, a known session and an archived body separately. Readiness cannot establish storage or encoder availability. |
| Index backlog | Watch `pending_embeddings` and `text_index.pending_batches`. A stalled `indexed_through` behind `committed_through` can indicate a frame read failure. Pending text can delay archive uploads. Errors identify the operation and omit upstream details. Check free space. |
| Archive backlog | Compare the active segment number with the archived count. Track object requests, fetched bytes and retries. A widening gap can indicate stalled uploads. Check the archive service and permissions. |
| HTTP 409 | Reload the head or revision and reconcile conflicting neighbors. For a lost acknowledgment retry the same operation ID and payload. |
| HTTP 503 | Back off on overload. A database read waits up to 100 ms per admission step. Archived body reads acquire a body slot before a database worker. Active reads hold capacity until I/O completes even after disconnect. |

Consumers should persist the last processed change cursor with the store UUID, tolerate duplicate delivery and load a pinned page after an unexpected revision. See [session changes](revisions.md).

To shut down, stop routing new traffic and send SIGTERM. The server ends live streams, gives requests in progress up to 30 seconds, stops workers and joins the write queue. S3 reads have a 30-second end-to-end deadline. Uploads including collision checks have 120 seconds. Shutdown cancels outstanding S3 work after HTTP drain. Compose allows 45 seconds. Increase the grace period for slow I/O. After forced termination or a fenced writer, stop ingestion, preserve the volume, investigate storage errors and verify the reopened store before retrying ambiguous writes. Leave the catalog, lock and segment files intact.

## Backup, verification and restore

Choose a backup interval based on acceptable data loss. Test restore time before relying on a recovery plan. LinkedFlow provides no automatic replication or failover.

### Local stores

Use independent copies for backups and test restores. Writable catalogs and active
segments must be regular files. On Unix the engine also rejects additional hard links
to those files because recovery can change their contents. Do not use `cp -al` for a
working copy. A strict open rejects an empty catalog. Restore a complete backup if
the catalog is missing or truncated.

Stop producers and the writer. Set `LF_DATA` to the database directory. Use private backup and recovery directories with fresh destination names.

```sh
lf "$LF_DATA" stats
lf "$LF_DATA" verify
lf "$LF_DATA" backup /backups/run.lfpack
lf /recovery/test.lfdb restore /backups/run.lfpack
lf /recovery/test.lfdb verify
lf /recovery/test.lfdb stats
```

Backup verifies the source before copying it. Allow time for an extra read of the catalog and transcript frames. Keep the snapshot encrypted on separate storage. Restore only trusted packs. A checksum detects corruption but cannot authenticate the sender. Restore checks the extracted segment lengths against the catalog and verifies the staged store before publishing it. Compare store UUIDs, counts, revisions, sample histories and search results.

`verify` checks reachable frames, catalog invariants, scalar filters and the structure of keyword trees, including compressed blocks, ordering and Bloom filter membership. It does not re-tokenize every message to prove that the index contains every term.

Use `restore FILE.lfpack MAX_BYTES MAX_SEGMENTS` to limit the unpacked catalog plus segment bytes and total segment count, including the active segment. Both limits default to the largest unsigned 64-bit value. Budget additional disk space for filesystem overhead and catalog conversion. These limits cover extracted input, excluding temporary copy-on-write pages. Use a private, stable parent directory and keep other processes from changing destination paths.

### Archived stores

Stop the writer, snapshot the complete hot directory and retain **every referenced object** for the entire recovery window. Preserve the model and archive configuration and arrange secure access to the credentials. Restore to an isolated location and run `linkedflow-server verify` with the archive configured. Verification can incur network charges. A recovered store retains its UUID. To test writes, use an isolated copy of the archive with its own namespace.

Directory and S3 archives require immutable segments. Keep a directory archive separate from the hot `segments` directory. An S3 backend must support create-if-absent, HEAD and byte ranges. On an existing key the server compares the object contents. A collision leaves the hot copy in place. Investigate store identity and competing writers before resuming.

### Recovery checks

- Opening the store removes an empty successor after an interrupted rotation. A nonempty successor or a short active segment stops recovery. The server additionally checks sealed local file lengths before serving. Embedded callers can run `Engine::check_local_segments`. These checks cannot detect same-length corruption or missing archive objects. Verify the entire recovered volume offline before routing traffic.
- A crash between publication of an archive reference and local removal can leave a redundant hot segment. Reads and verification still require the archive object. Preserve the local copy until the object is independently verified.
- For missing or stale scalar filter entries, preserve the stopped database and check the stored metadata first. Run `lf COPY.lfdb rebuild-filters` on a private local copy, then verify and test queries. With an archive, use `Engine::rebuild_filters` on a handle configured for that archive. One transaction replaces the scalar bitmaps and needs space for both copies. The rebuild cannot repair the underlying metadata.

## Catalog maintenance and rollback

**Back up before changing the binary.** Save the build, model, UUID, cursor and counts. Test the change on an isolated copy. Stop the writer and mirror together. Preserve the original directory, offsets and archive objects. Keep the matching binary available for rollback.

A restore [converts the catalog](engine.md#catalog-format) and verifies the store in a staging directory. The pack stays unchanged. For a directory copy, check `stats`. If `upgrade_available` is true or opening requires an offline upgrade, run the commands below. An upgrade holds the exclusive lock and requires no archive credentials. Allow disk space for replacement event and posting tables alongside the source pages. Repeating the command on a current catalog is safe.

```sh
LF_EXPECTED_STORE_ID="$saved_uuid" lf COPY.lfdb upgrade
LF_EXPECTED_STORE_ID="$saved_uuid" lf COPY.lfdb verify
lf COPY.lfdb stats
```

Set `saved_uuid` from the original deployment record. For archived stores run `linkedflow-server verify` with the copied path, pin and archive configuration in place of the local verification and use `linkedflow-server stats`. The pin requires an existing store. Leave it unset for `init` and `restore`. Check the UUID, cursor, counts, forks, scoped searches and pending index work before switching over.

### Disk management

`lf DATABASE space` reports the catalog file length, per-table bytes including page overhead, local segment bytes, page size and fragmentation. Body posting trees share the `postings` total. The fragmentation figure includes both unused pages and gaps inside partially filled pages. It is an upper bound on possible savings. On Unix, `catalog_disk_bytes` and `local_segment_disk_bytes` measure allocated blocks, which can differ from file lengths for sparse files. Other platforms report file lengths. Archive objects and backups are separate.

The server packs closed keyword trees and merges adjacent sealed trees in the background. This frees catalog pages for reuse. The file can stay at its high-water mark. Monitor `packed_trees`, `posting_trees`, disk headroom and `text_index.pending_batches` together. Allow space for old and new pages to coexist while readers hold snapshots.

Schedule `lf DATABASE maintain` or `linkedflow-server maintain` during an exclusive maintenance window. Both `maintain` and `compact` pack eligible runs first, including an active tree with at least 4,096 lists. The next append then starts a new tree. Run `lf DATABASE flush-index` first on a stopped local store if deferred batches are blocking progress. For archived stores, let the server drain them before shutdown.

`maintain` reports the number of packing and merge operations in `packed_runs`, the page compaction mode, whether redb moved pages (`compacted`) and file sizes before and after. It decides on page compaction after packing. The decision discounts unallocated holes in sparse files and requires at least 32 MiB of waste. The balanced mode moves free space to the tail when estimated free pages reach 20% of the file. Otherwise maximum compaction packs partially filled leaves when total fragmentation reaches one third. Smaller stores and lightly fragmented catalogs skip page compaction. The `maintenance` field in `space` previews the page decision at the time of the scan. Packing can change that decision. Packing active pages can slow subsequent inserts, so keep the scan and compaction off the request path.

Compressed segments rotate at the configured size and can be archived automatically. They contain immutable records, including history shared by forks. Catalog compaction leaves them intact.

To force maximum page compaction on a local store, stop its writer and run the following. The `compact` command reports true if it packed a tree or moved pages.

```sh
lf "$LF_DATA" space
lf "$LF_DATA" compact
lf "$LF_DATA" verify
lf "$LF_DATA" space
```

Confirm counts, filtered searches and a pinned fork before starting one writer. To roll back, stop that writer and restore the backup to a fresh location with the binary that wrote it. Preserve the changed store and reconcile later writes from producer logs before switching traffic. Never edit the catalog by hand.

### Repack a local transcript store

`lf SOURCE.lfdb repack NEW.lfdb` combines adjacent small singleton frames in a separate store. Use it when many messages were committed individually. Measure `local_segment_bytes` before and after. Stores written in batches may save little. A compressed frame is the unit of a point read, so combining frames can increase bytes read for a single message.

1. Stop the writer. Take an independent backup. The source needs all segments on local disk and no archived segments. Use a private, existing parent directory outside the source, with room for a second catalog, all segments and temporary compaction pages.
2. Choose an unused destination. The command checks the source, writes a staged copy, verifies it and publishes the directory. It preserves event IDs, order, revisions, search indexes and pending work. The source stays available for rollback. Previously shared frames and large frames are copied intact.
3. Check the new UUID and compare both stores. The following example scopes UUID pinning to each invocation.

```sh
LF_EXPECTED_STORE_ID="$saved_uuid" lf SOURCE.lfdb space
LF_EXPECTED_STORE_ID="$saved_uuid" lf SOURCE.lfdb repack NEW.lfdb
env -u LF_EXPECTED_STORE_ID lf NEW.lfdb stats
env -u LF_EXPECTED_STORE_ID lf NEW.lfdb space
```

Before switching traffic, update the path, UUID pin and any consumer checkpoints associated with the store. Archive keys use the new store UUID. Check representative queries, forks and the change cursor. Keep only one writer active. Once the copy accepts writes, a rollback also requires replaying those writes.

See [storage and search](engine.md) and [benchmarks](benchmarks.md) for sizing.
