# LinkedFlow server

The optional Rust server owns one database directory. Clients share that process over HTTP and resume live updates from a change cursor. The local [Rust commands](../README.md) open the database directly and need exclusive access. Stop the server before using them on its directory.

## Start a local server

Use Docker Compose for the HTTP server and optional encoder. The example client and browser console use Node 22.18 or newer. Run the commands from the repository root.

```sh
npm ci
node tools/client/setup.mjs
docker compose -f compose.yaml -f compose.encoder.yaml up -d --build --wait
npm run db -- stats
npm run db -- ui
```

Skip setup if you have a private `.env` with a random `LF_TOKEN` of at least 32 bytes. Setup refuses to overwrite an existing file. The first build downloads the pinned MiniLM model and checks its digest. Compose waits for the encoder’s private `/ready` endpoint before starting the engine. The API listens on loopback port 7484. The default Compose volume is separate from databases opened by the local CLI.

To stop both services and keep your data, run `docker compose -f compose.yaml -f compose.encoder.yaml down`. Omit the encoder file if you started only the engine. Adding `-v` removes the database volume.

**Run [the console](http://127.0.0.1:7485) only on a trusted single-user host.** Its loopback proxy holds the token. Other local processes can use that access to read history and, with a writer token, create sessions and forks. Do not forward the console port. Stop the proxy with Ctrl+C when finished.

For an engine without inference, run `docker compose up -d --build --wait`. You can still supply embeddings. The default Compose model ID stays the same so you can add the encoder later. Stop both containers with `docker compose -f compose.yaml -f compose.encoder.yaml stop`. The named volume retains the database.

For a native server, export your own `LF_TOKEN`, set `LF_DATA` to a durable directory, and run `cargo run --locked --release -p linkedflow-server --features s3`. The native model ID defaults to `external-384`. Set `LF_EMBED_MODEL=sentence-transformers/all-MiniLM-L6-v2` **before first open** and `LF_EMBED_URL=http://127.0.0.1:7486/v1/embeddings` to use `uv run --python 3.12 embeddings/encoder.py`. Use a loopback URL or the private Compose encoder. Endpoint URLs must omit credentials, queries and fragments. Cargo does not load `.env`.

## Try it

In another terminal, create a session, feed it example events and try both retrieval modes.

```sh
SESSION=$(npm run -s db -- new "Investigate duplicate requests" | node -pe 'JSON.parse(require("fs").readFileSync(0)).id')
npm run -s db -- pipe "$SESSION" < docs/events.jsonl
npm run db -- ls waiting
npm run db -- stats
npm run db -- search --semantic "Should we try again?"
npm run db -- search --keyword '"duplicate requests"'
npm run db -- follow "$SESSION" 0
```

Wait for `pending_embeddings` to fall to zero before judging semantic results. `follow` replays history after the given depth, then waits. Stop it with Ctrl+C. Select **Fork here** on any event in the console, or run `npm run db -- fork ENTITY_ID "Try another approach"`. The new session includes that event and its ancestors. Its next append uses that event ID as the expected head.

`pipe` reads one JSON event per line, redacts supported patterns in the body and metadata, and prints each committed head. An invalid event stops the command and reports its line number without printing the input. Earlier acknowledged events stay committed. If the client cannot confirm a line, inspect the session before retrying. The server may have committed the event before the connection closed.

```sh
npm run db -- import codex /path/to/rollout.jsonl "Cache changes"
npm run db -- import claude /path/to/session.jsonl "Investigation" --follow
npm run db -- show SESSION_ID
npm run db -- get ENTITY_ID
npm run db -- export SESSION_ID codex /path/to/output
npm run db -- changes 0
```

Import and export use Session Foundry adapters. Import redacts supported patterns, polls the file when following, and stops on a rewritten prefix. It rereads changed files and retains a digest of the accepted prefix between polls. A fresh import creates another session. A persistent producer should store its own checkpoints and use the HTTP batch API below. Export writes portable conversation history with a new native ID. Live process state, tool permissions and uncommitted working files stay on the agent machine.

When the server rejects a batch because it exceeds the request or keyword limit, the importer splits it into smaller batches with the same event IDs. If a single event still exceeds a limit, import stops. Native imports split normalized events above 240,000 serialized bytes into ordered `transcript_part` fragments. Export reassembles complete events. Fork at the final fragment to include the entire message. See the [mirror guide](mirror.md).

## HTTP API

For payload examples and the distinction between session revisions, metadata revisions and change cursors, see [Editing sessions](revisions.md).

Send `Authorization: Bearer <LF_TOKEN>` on all routes except `GET /health` and `GET /ready`. Send JSON with `Content-Type: application/json`. Producers must redact sensitive content before transmission. The primary token permits all reads and writes. An optional distinct `LF_READ_TOKEN` permits GET, HEAD and POST /search only. `setup.mjs` creates both tokens. Both credentials can read all transcripts in the store.

For read-only monitoring, provide the reader token as `LF_DB_TOKEN` and keep the writer credential off the monitor. The single-server client uses `LF_TOKEN` only if `LF_DB_TOKEN` is absent. An empty or invalid override stops the command before any request. Tokens must contain 32–512 printable ASCII characters without whitespace.

The server negotiates gzip for JSON responses of at least 1 KiB. SSE stays uncompressed. The Node engine client sends gzip on large JSON uploads when smaller. Both compressed and decoded bodies are capped at 4 MiB. Large, densely nested documents are limited to 100,000 structural separators and opening brackets outside strings. Use `latest=0..10` on session GETs, `embedding=false` on individual entity GETs, or `summary=true` on session history and session streams to omit unnecessary fields. Summary reads avoid loading bodies from the archive.

JSON read replies larger than 16 KiB share a 64 MiB budget for outstanding serialized buffers before compression. A full budget returns HTTP 503. Back off before retrying.

SSE frames larger than 1 KiB share a separate 32 MiB budget while queued for the socket. If a frame cannot fit, the server closes that stream before sending the frame. Reconnect with backoff and pass the last completely processed event ID as `Last-Event-ID`. Both budgets exclude write acknowledgments, socket buffers, and temporary query and page memory. A socket blocked on output for 30 seconds is disconnected. Idle readers with no pending output are unaffected.

| Request | Behavior |
| --- | --- |
| `GET /health`, `GET /ready` | Process liveness and writer readiness. See the [probe behavior](operations.md). |
| `POST /sessions` | Accepts `{"title":"Investigate","from":"ENTITY_UUID"}`. Omit `from` for an empty session. Optional `orgId` and `ownerId` set the scope. Use `source` together with `from` to pin the fork to a revision and depth. Optional `updatedAt` sets the initial activity time for imports. |
| `GET /sessions?limit=20&waiting=1&before=SESSION_UUID` | Optional `orgId` and `ownerId` filter the feed. Most recent activity first with up to ten event summaries per session. |
| `GET /sessions/{id}` | Head, depth, base, state, needs_input and latest summaries. |
| `POST /sessions/{id}/entities` | Append in array order using the example below. |
| `GET /sessions/{id}/entities?after=0&limit=50` | Oldest first, including shared history. Pin `revision` across pages and advance by the last returned depth until empty. Pages can stop early at 4 MiB of decoded event data. |
| `GET /sessions/{id}/context?tokens=8192` | Newest contiguous [context window](engine.md#context-windows), oldest first. Defaults to 400,000 tokens. Set `tokens` to any positive budget, including a larger one. Use `meta.tokenCount` for measured counts. |
| `POST /sessions/{id}/insert` | Insert at a verified gap using an operation ID and expected revision. |
| `POST /sessions/{id}/update` | Change owner, org or state using the session revision. |
| `POST /entities/{id}/metadata` | Patch top-level fields using the entity metadata revision. |
| `GET /entities/{id}` | Full body, metadata, parent, up to 100 direct forks and the reconstructed normalized embedding if present. |
| `POST /search` | Accepts `orgId`, `ownerId` (alias `userId`), `authorId` and typed `filters`. Returns ranked entities and sessions, actual retrieval mode, model and cosine where available. |
| `POST /embeddings` | Fill missing vectors using `{"model":"MODEL_ID","items":[["ENTITY_UUID",[...]] ]}`. Existing vectors are immutable. |
| `GET /changes?after=0&limit=100` | Workspace cursor for creates, batches, corrections, metadata patches and session updates. |
| `GET /changes/stream?after=0` | Live server-sent events named `change`. A batch reports inclusive `first` and `through` depths. Creation has `first=0`. |
| `GET /sessions/{id}/stream?after=0` | Append-only sessions emit `entity` per depth. Use the changes stream after edits. Both streams honor `Last-Event-ID` ahead of `after`. |
| `GET /revision`, `GET /stats` | Workspace high-water mark, counts, model, indexing backlog and archive status. |

```json
{
  "expectedHead": null,
  "entities": [
    {
      "id": "135eb850-7d76-486e-b486-cd3676cfecce",
      "kind": "assistant",
      "body": {"text": "Which branch should I deploy?"},
      "meta": {"project": "checkout"},
      "state": "waiting"
    }
  ]
}
```

Generate a stable UUID for each event. The first parent is mandatory and is null only for an empty history. On timeout, resend the same batch and parent. Identical retries return `replay: true`. On 409, reload the head and reconcile or fork. Creation assigns a server ID and has no retry key. Use backoff on overload. An append acknowledges durable storage. It never sends keystrokes to an agent.

Batches accept 1–100 events and up to 4 MiB. A non-null JSON body is limited to 1,024,000 serialized bytes and metadata to 4,096 bytes. The Node client also enforces 256,000 serialized JS characters per body. Use `idle`, `running`, `waiting`, `done` or `error`. `addedAt` accepts RFC 3339 and defaults to server time. Future times are clamped. List, history and search limits are 1–100.

### Retrieval

The server worker publishes queued body terms and [packs closed keyword trees](engine.md#background-packing) on startup and after commits. New writes index text inline by default. Set `LF_DEFER_TEXT_INDEX=true` to queue eligible batches. Ordinary keyword and hybrid searches wait for pending body text. `POST /search?allowIndexLag=true` returns immediately against the available index and may omit recent matches. Its `text_index` object reports `indexed_through`, `committed_through` and `pending_batches` in the same snapshot. Check `indexed_through >= revision` to know when an acknowledged append is covered. Supplied embeddings, metadata, history and live changes are available at commit.

```json
{"q":"recover access to an account","mode":"hybrid","halfLifeDays":14,"minSimilarity":0.25,"limit":10}
```

- `auto` uses hybrid search when an encoder is available. Quoted phrases request keyword search. Encoder failure sets `embedding_unavailable` and returns keyword matches.
- `semantic` and `hybrid` require a query embedding or working encoder. `keyword` skips inference. `before` is an exclusive RFC 3339 timestamp. `minSimilarity` filters vector matches only.
- Supply a nonzero vector of 384 finite coordinates as `embedding` on an event or search. Provide `embeddingModel` on the batch or query to check the model ID. Untagged vectors are assumed to match. An explicit embedding without query text works for semantic search.
- Omit `vectorCandidates` to score all eligible int8 vectors. For faster approximate search try `"vectorCandidates":1024` and compare recall against the default on your data. Supported budgets range from 1 to 32,768. Set `LF_VECTOR_CANDIDATES=1024` before starting the Node client or browser console to use this budget there.

## Deploy

Run one replica of [Dockerfile](../Dockerfile) with an SSD-backed persistent volume at `/store`, writable by UID 10001. The supplied [Compose file](../compose.yaml) works on a single cloud VM. Keep the encoder private. Put the API behind HTTPS with authorization forwarding, response buffering disabled for SSE and an idle timeout above 15 seconds. For an unpinned server, set `LF_DB_URL` and `LF_DB_TOKEN` on the Node client machine. Use a bare HTTPS origin for `LF_DB_URL`, without credentials, path, query, or fragment. HTTP is allowed only on loopback. Keep the UI local.

When the server sets `LF_EXPECTED_STORE_ID`, configure [workspace routing](cloud.md#provision-and-route) with `LF_DB_ROUTES` and `LF_WORKSPACE` even for one server. This sends the required `X-LinkedFlow-Store` header. A missing or mismatched header returns HTTP 421.

The searchable catalog and hot segments require durable disk. Optional S3-compatible storage offloads sealed bodies only. Set `LF_BUCKET`, `LF_AWS_REGION`, `LF_AWS_ACCESS_KEY_ID`, `LF_AWS_SECRET_ACCESS_KEY` and optionally `LF_AWS_SESSION_TOKEN` or `LF_ENDPOINT` in Compose. Native builds use standard AWS credential variables. Grant read/write access to a dedicated bucket, retain objects and keep its configuration stable. A native server can use `LF_ARCHIVE_DIR` instead. See [operations and backup](operations.md) before storing irreplaceable data.
