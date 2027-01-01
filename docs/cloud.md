# Running LinkedFlow across hosts

Scale out by placing independent workspaces on separate [Rust servers](server.md). Each store has a durable UUID, one active writer and its own directory. The application authorizes each request and selects a workspace. Reads, writes, search, forks, embedding jobs and streams all go to that workspace's server.

```mermaid
flowchart LR
  S[Application] --> R{Workspace lookup}
  R -->|alpha| A[Server A]
  R -->|beta| B[Server B]
  A --> D1[(Volume A)]
  B --> D2[(Volume B)]
  A -->|Sealed segments| C[(Object storage)]
  B -->|Sealed segments| C
```

A fork shares history within its store. Reassigning a session owner or organization leaves the store unchanged. Persist the store UUID alongside revisions, operation IDs and consumer cursors. An API token grants access across the store, so keep independent trust boundaries separate.

## Provision and route

1. Follow [server provisioning](operations.md#provisioning-a-server). Give each workspace a persistent directory, a unique writer token and a fixed model. Record the `store` UUID from `lf DATABASE.lfdb stats` offline. For an archived database use `linkedflow-server stats` with the original archive configuration and the writer stopped.
2. Set `LF_EXPECTED_STORE_ID` to that UUID. This requires an existing catalog and checks its identity before segment recovery. Clients must supply `X-LinkedFlow-Store` on every authenticated request. Missing, duplicate, malformed or mismatched values return HTTP 421. An unpinned server also checks the header if present. Health and readiness probes remain public.
3. Give servers separate HTTPS origins. Forward the store header through proxies. Configure the optional Node client with a trusted JSON file like this one. Restrict write access to the file because it controls where the client sends credentials.

```json
[
  {"workspace":"alpha","store":"c980e351-df5c-448a-bd59-d075a33973a1","origin":"https://alpha.db.example","tokenEnv":"LF_ALPHA_TOKEN"},
  {"workspace":"beta","store":"c0b7cfb4-3547-4d48-9ce4-2c62ed7b7961","origin":"https://beta.db.example","tokenEnv":"LF_BETA_TOKEN"}
]
```

Replace example UUIDs and origins with the recorded values. Supply the named token variables through a secret manager or process environment. Run these commands from the repository with Node 22.18+.

```sh
npm ci
export LF_DB_ROUTES=/etc/linkedflow/routes.json
LF_WORKSPACE=alpha npm run db -- stats
LF_WORKSPACE=beta npm run db -- search --keyword retry
```

The [client](../tools/client/placement.ts) validates the file once per command and loads the selected token. Duplicate workspace names or store UUIDs, partial configuration and unknown workspaces fail closed. Retries and SSE reconnects use the selected route. Unset both routing variables only for a server without a store pin. The embedded `lf` command always opens a local path.

## Move a workspace

Multiple stores can share a host if their combined memory and I/O fit. Use a separate directory, port, origin and credential per process. A new host can take new workspaces immediately. To move an existing workspace, transfer it as a unit.

1. Stop routing new work. Drain producers and stop the old writer. Prevent automatic restart against a stale copy. Record the final revision and UUID.
2. Move the volume or restore a [verified backup](operations.md#backup-verification-and-restore). Preserve the model ID and all referenced immutable objects. Verify the store, sample histories and search results on the destination.
3. Compare the UUID **and** final revision. Start the pinned destination, switch the route atomically, recreate clients and resume consumers from their saved cursors.

A restored copy retains its UUID. Pinning alone cannot detect a stale copy or stop two writers on separate volumes. Replication, failover, transactions across stores and global search ranking require coordination outside LinkedFlow. If one store outgrows its host, place future independent projects in separate stores where cross-store forks are unnecessary.

## Cost and performance

Keep compute, volume and archive close together. Budget disk capacity and I/O, object storage, request counts, transfer, compute, model inference and backups separately.

- **Hot storage.** Offload moves sealed transcript segments. The catalog retains indexes, embeddings, previews, changes and revision roots. Compaction reclaims unused pages while retaining revisions. The catalog and active log still need durable disk.
- **Writes.** Group appends when latency permits. The default segment target is 32 MiB. Larger segments reduce object count and increase temporary upload memory. A segment has 30 seconds to upload in full, so size it for the bandwidth to the object store. Reserve space for a delayed upload queue.
- **Reads.** Use summaries and change cursors for monitoring. The engine can combine up to 32 adjacent requested frames in a single segment, up to 1 MiB compressed and 4 MiB decoded. Larger individual frames remain readable separately. A cache hit, gap or segment boundary ends the combined read. Verification bypasses the cache.
- **Search.** Keyword and vector retrieval use the local catalog. Cache budgets and filter selectivity affect query latency. Broad searches still scan signatures or full vectors. Measure with your own workload using the [benchmarks](benchmarks.md).
- **Capacity.** When archival is enabled, full body requests can use at most three of the four blocking read workers. Budget additional memory for decoded pages, uploads, query buffers, sockets and the OS.
- **Telemetry.** Monitor deltas in `cold.range_requests`, `cold.fetched_bytes` and `cold.hits` from `GET /stats`. These count logical range calls, payload bytes and frame cache hits. Provider telemetry covers retries, duplicate-upload checks and billing.

Use a direct HTTPS object endpoint with certificate verification and conditional create support. The Rust S3 client bypasses proxies and disables redirects. Custom plaintext endpoints are limited to literal loopback addresses or localhost for tests. Retrying an existing key checks the full object in bounded chunks.

## Local cloud-path test

The test uses generated events and dummy credentials with two disposable servers and an in-memory object endpoint on loopback.

```sh
cargo build --locked --workspace --all-features
npm ci
LF_TEST_BIN_DIR=target/debug npm run test:cloud
```
