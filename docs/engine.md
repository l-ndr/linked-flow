# LinkedFlow storage engine

LinkedFlow is an embedded Rust database for conversations. One process owns a store directory. Threads share an [`Engine`](../crates/linkedflow/src/engine.rs) for concurrent snapshot reads and serialized writes. The local `lf` CLI holds that lock until it exits. For multiple processes, open the store once in a service and send requests to it.

A session can share history with its forks. Keep related sessions together and distribute independent workspaces across stores. The caller handles placement, authorization and failover. See [session edits and forks](revisions.md), [deployment](cloud.md) and [benchmarks](benchmarks.md).

## What lives on disk

```text
work.lfdb/
  LOCK                 exclusive process lock
  index.redb           catalog and search indexes
  segments/
    <store>-<id>.lfs   compressed transcript frames
```

The catalog uses copy-on-write B+ trees in redb. Its manifest identifies the store UUID, embedding model, catalog format, global sequence, active segment, committed byte offset and highest archived segment. Each entity, session creation, session update and metadata patch consumes a sequence number. External UUIDs map to internal sequences.

| Data | Organization | Read path |
| --- | --- | --- |
| Entities | Sequence → original session, birth depth, parent, time, kind, state, retry digest, vector flag and frame location | Look up an ID, then read and decompress its frame when the body is needed. |
| Session order | Persistent [AVL tree](../crates/linkedflow/src/session/order.rs) of contiguous sequence ranges, with a root for each session revision | Read overlapping ranges for a page. Inserting or forking copies only affected paths and shares unchanged subtrees. |
| Session feed | Activity and waiting indexes by update time and session UUID, plus organization and owner indexes | Read newest first, with zero to ten event summaries per session. |
| Metadata | Entity sequence → metadata revision and JSON, plus typed equality indexes and text postings | Patches change the metadata indexes separately from body text and vectors. All forks see the current metadata. |
| Search | Body, metadata and title postings, quantized vectors and binary signatures | Rank from catalog data, including for archived bodies. |
| Changes | Cursor → session ID, affected depths and edit details | Read committed changes strictly after a saved cursor. One batch yields one change. |

Appending advances session activity to the later of its prior activity and the newest appended time. An insert or session update uses commit time. Metadata patches leave session activity alone. Set both `updatedAt` on creation and `addedAt` on events to preserve historical activity during imports. Feed pagination is live, so an update can move a session between pages.

### Recent text previews

Each session [caches snippets](../crates/linkedflow/src/session/preview.rs) for up to ten events in its current order. A snippet holds at most 120 Unicode characters. The engine compresses a preview row of at least 128 bytes with Zstandard level 1 when that saves space. A fork reuses available cached snippets without reading cold storage. An empty `preview` can mean a cache miss. Load the entity with `lf work.lfdb get ENTITY_UUID` for the full body. Older events remain searchable.

### Context windows

`lf work.lfdb context SESSION [TOKENS]` and `Engine::context(id, budget)` return the newest contiguous slice in chronological order. The default is 400,000 tokens. Clients can request a smaller or larger positive budget on each call, for example `lf work.lfdb context SESSION 800000`. The engine walks the order tree backward in pages of 100 within one snapshot. It reads the catalog first and fetches only selected bodies, combining adjacent archive reads. Idle sessions reserve no context buffers. Recent data can stay in the shared page and frame caches.

Record a positive integer in `meta.tokenCount` for the model you intend to use, for example `{"kind":"user","body":"Hello","meta":{"tokenCount":1}}`. A metadata patch can correct the count across forks. Keep the tokenizer consistent and reserve room separately for prompts, tool schemas, formatting and output. For missing or invalid counts, LinkedFlow charges one token per four uncompressed record bytes, rounded up. This heuristic can undercount code, binary encodings and non-English text. Check the final prompt with the model tokenizer.

The result includes the session revision, current depth, budget, charged `tokens`, `estimated_entities` and an `entities` array. Each entity includes `tokens` and `estimated`. The first limit reached sets `cutoff` to `tokens`, `bytes` (4 MiB of decoded records and stored metadata) or `entities` (2,048). A complete window has a null cutoff. An oversized head yields an empty array. The engine never skips a newer message to fit an older one. A client can use the returned revision to page through earlier history. Recheck tool-call pairs at the window boundary.

### Write and recovery path

1. A batch contains 1–100 events and fits within the 4 MiB command limit. The writer checks the expected head and validates IDs, payloads and supplied vectors. Append and insert fingerprints sort JSON object keys recursively while preserving array order. Retry with the original parent or operation ID and payload. For legacy insertion-order fingerprints, replay with the original key order and the same JSON feature settings.
2. The [group commit queue](../crates/linkedflow/src/storage/group.rs) lets concurrent callers share a durable commit. An idle writer starts immediately. Under contention the oldest waiter can collect peers for up to 250 µs, stopping at eight commands or 128 KiB. A caller returning within 2 ms of a shared commit can collect peers once more. Admission blocks when the next group would exceed 64 commands or 16 MiB.
3. Each multi-event batch packs bodies into independently decodable [Zstandard frames](../crates/linkedflow/src/storage/log.rs) at level 3, targeting 128 KiB of raw data. A larger event gets its own frame. Each 16-byte header contains `LFB1`, total frame size including the header, decoded size and CRC32 of the compressed payload. The catalog records both the frame's file offset and the entry's byte range inside the decoded frame.
   Within one commit, adjacent single-event appends can share up to 8 KiB of decoded data and 100 records per frame. This adds no waiting period. Cross-session sharing requires both organization and owner to be present and equal at write time. These mutable labels do not isolate data. Use separate stores for separate trust boundaries. A fork, repair or metadata edit flushes the pending frame before reading earlier events in that commit.
4. The writer appends the group's frames, calls `sync_data`, rotates the segment if needed, then commits the catalog transaction with the new tail. Metadata-only changes need no transcript write. Readers see a consistent snapshot. Check both the outer storage result and every per-command result from `write_group`. A conflict can reject one command while others commit.
5. A storage failure blocks further writes until reopen. On restart the engine trims bytes beyond the committed tail and removes an empty orphan successor from an interrupted rotation. A short active segment or unexpected nonempty successor prevents opening. After an uncertain acknowledgment, check the published state before retrying.

The catalog is essential to recovery. The segment files alone cannot reconstruct session order, metadata or search state. For a point lookup, the reader uses positional I/O at the stored frame offset. Linux readers request random-access advice to avoid unnecessary read-ahead.

### Deferred body indexing

`write` and `write_group` publish body postings with the commit. `write_group_deferred` can defer body text indexing for imports. A mixed group takes the immediate path. History, changes, metadata and supplied embeddings stay visible at commit. Interior inserts always index inline.

- The [durable queue](../crates/linkedflow/src/search/indexing.rs) references up to 4,096 batches of at most 128 KiB each. Larger batches and overflow index inline. A pending batch holds back archive offload of its segment and subsequent segments.
- Embedded callers schedule `index_pending()` until it returns zero, including after reopen. Each call takes up to 64 batches and 512 KiB of source data. The worker prepares postings outside the writer lock and commits them with removal of their queue entries. The server worker drains the queue on startup and after commits. Set `LF_DEFER_TEXT_INDEX=true` to defer new eligible writes.
- Keyword and hybrid `search` calls wait for pending text to catch up. `flush_text_index()` or `lf work.lfdb flush-index` does the same at a checkpoint. Pure vector searches skip this wait.
- `search_indexed` accepts partial text results and reports progress from the same snapshot. Compare `text_index.indexed_through` with the desired change cursor. Newer inline results can already be present. Embeddings have a separate queue.

## Retrieval and embeddings

### Scope and limits

The [query planner](../crates/linkedflow/src/search/filter.rs) reads matching session ranges and masks out unrelated events before ranking. Each indexed metadata key and scalar value has a Roaring bitmap per block of 65,536 sequences. Predicates intersect one block at a time. A search can use up to 262,144 session ranges and a 16 MiB bitmap budget per predicate, charged by encoded size plus 64 bytes per block. Exceeding either limit returns an error. Narrow the scope or split the workspace.

Small selections probe content batches and score eligible vectors directly. The normal cutoff is the event count divided by 512, clamped to 4,096–65,536 IDs. For exhaustive semantic searches restricted only by session scope, the planner can raise the cutoff to one sixth of the vector count, subject to the same cap. This requires at least four events per range on average and no `before` timestamp. Long adjacent runs use range reads. Interleaved vector timestamps can force point lookups.

### Keywords

[Text search](../crates/linkedflow/src/search.rs) indexes JSON string values, including nested strings. It lowercases Unicode alphanumerics and underscores, preserves complete hyphenated UUIDs and skips tokens longer than 256 bytes. A query accepts up to 32 tokens and 2,048 bytes. All terms must match for a keyword hit. Terms can span body and metadata, but a quoted phrase must occur within one string.

Each [body posting tree](../crates/linkedflow/src/search/postings.rs) covers a run of batch sequences. The engine selects the tree by sequence even for delayed indexing and backdated events. A batch writes one posting list per distinct term, with a limit of 65,536 distinct terms per index. Each list stores document offsets, ages relative to the newest event in the batch and delta-coded word positions.

Keys sort by term, newest batch time and first sequence. Whole-second timestamps and short run-relative offsets use fewer bytes. Extended encodings preserve microseconds, outlying dates and large offsets. The writer sizes new trees by group volume and prior split count. A query merges matching batches by time across trees and can stop when older batches cannot improve the newest 1,024 hits. A sparse filter plan opens only trees that cover eligible sequences. Broad queries still have to consult every tree, even for a miss.

#### Background packing

The active tree accepts inserts. Its rotation target ranges from 4,096 to 262,144 posting lists. The writer reserves space for queued batches and can exceed the target by the last batch. A closed tree stays writable by the deferred indexer until every batch in its sequence range has been published.

[Packing](../crates/linkedflow/src/search/postings/packed.rs) groups consecutive lists for each term, shares batch and document fields and compresses blocks independently with Zstandard. Each block keeps its first key for range and point lookups. The encoder targets about 3,650 compressed bytes based on the observed ratio. If a small block would cross a 4 KiB leaf boundary, the encoder tries a stronger compression level and keeps the smaller result. A Bloom filter can rule out absent words. Hits still require an exact key match. The same ranking and phrase code reads both forms.

The [directory](../crates/linkedflow/src/search/postings/packed/directory.rs) stores a minimum and byte width for each field. A constant field takes no per-row space. A lookup jumps directly to the requested row and adds the minima back to its offsets. This adapts [frame-of-reference compression](https://duckdb.org/2022/10/28/lightweight-compression) to small records with frequent random reads.

The library starts no threads. Run this loop in one background worker at startup and after writes. Coalesce notifications and arrange to wake again if a write arrives during the scan.

```rust
while db.index_pending()? != 0 || db.compact_postings()? {}
```

`compact_postings()` seals one run or [merges](../crates/linkedflow/src/search/postings/packed/merge.rs) neighboring sealed runs. The worker prepares the replacement outside the writer lock. A single catalog transaction publishes it and retires the old trees. Readers retain their original snapshot. Packing reads no bodies and advances no change cursor. A pending batch stops the scan. Empty runs, runs over 524,288 lists and runs exceeding 16 MiB of encoded keys, directory and blocks stay in their original form. The server prioritizes deferred work between runs.

Merging trades background writes for fewer trees per search, a tradeoff also described in [RocksDB’s compaction guide](https://github.com/meta/rocksdb/wiki/Universal-Compaction). A merge takes up to 16 adjacent runs, 196,608 lists and 4 MiB of encoded inputs. It decodes one block per input at a time and skips inputs with blocks above 256 KiB decoded. A flag in the resulting directory prevents another online merge of the same output, including after restart. The worker keeps document positions, timestamps and original batch identities. It never re-tokenizes text or rebuilds vectors. On reopening a store with a packed tail the online worker can start near the newest 32 runs. Offline [maintenance](operations.md#disk-management) scans from the start, merges partial groups and can also seal the last tree.

The engine caches immutable directories and matching lists by covered sequence range. A reader holding a [redb snapshot](https://docs.rs/redb/latest/redb/trait.ReadableDatabase.html) across a merge retains its original view. Directory admission stops at half the configured catalog cache, capped at 16 MiB extra. The list cache uses least-recently-used eviction at three eighths of the catalog cache, capped at 12 MiB extra. Entries estimated above 64 KiB bypass the list cache. Both allowances are per engine and include estimated bookkeeping. The budget excludes active readers, compression buffers and the pages being replaced. Wide searches merge one iterator per tree. Measure cold queries and memory on the intended shard size.

### Vectors

Each store pins one 384-dimensional model ID. Supply vectors from that model or run an external encoder. Appending a `message`, `user` or `assistant` without a vector queues it for enrichment. An inserted event of any kind also enters the queue if it lacks a vector. `pending_embeddings` reads up to 4,096 characters per event. `add_embeddings` fills missing vectors without changing session activity or emitting a change.

The [vector index](../crates/linkedflow/src/search/vector.rs) stores 384 signed int8 coordinates and a four-byte inverse norm per vector, before keys and page overhead. Queries use the same quantization. Returned embeddings are lossy normalized values. The [dot product](../crates/linkedflow/src/search/vector/dot.rs) selects AVX2 or Arm dot-product instructions at runtime where available and has a scalar fallback.

| Search path | Work performed |
| --- | --- |
| Default | Score all eligible quantized vectors and retain up to 1,024 positive cosine hits. |
| `vectorCandidates` from 1 to 32,768 | On broad selections, rank binary signatures by weighted sign disagreement. Fetch the best candidates in physical key order and rerank by int8 cosine. Small direct selections use exhaustive scoring. |

Successive exhaustive scans alternate directions to reuse pages near the end of the previous scan when the full index exceeds the cache. The direction is a per-engine hint. Each reader uses its own snapshot and the same score, time and sequence tie breakers.

A signature page holds 60 rows of 64 bytes each. A row contains 48 sign bytes, a timestamp and a sequence. The bounded cache keeps full immutable pages with time and sequence bounds. Queries skip disjoint pages and check partially matching rows individually. The reader uses its snapshot's page count and reads the mutable tail and uncached pages directly.

On AVX2 machines the cache transposes signatures for [parallel lookup](../crates/linkedflow/src/search/vector/lookup.rs). The row-oriented path uses weighted population counts. Both compute the same signature distance. Candidate selection trims the working list at twice the requested budget. **The budget limits reranking work.** Broad queries still scan eligible signatures and can grow linearly with the store. Measure recall against the default on representative queries.

### Ranking

The keyword channel ranks its newest 1,024 matches by term frequency. The vector channel ranks by cosine, with `minSimilarity` applying only to vector hits. Equal values share a rank. Hybrid search sums the contributions of matching channels for each entity and applies a time boost once.

```text
relevance = sum of 1 / (60 + rank) over matching channels
boost     = 1 + 0.75 × 2 ^ (−age_in_days / halfLifeDays)
score     = relevance × boost
```

The default half-life is 14 days. A session receives the better of its highest event score and a matching title's activity boost divided by 60. Event-level filters disable title-only hits. Unscoped search associates a shared entity with its original session. Searches scoped by organization or owner can return multiple matching occurrences with their respective session, revision and depth.

## Following commits

The [HTTP server](server.md) subscribes to wakeups before taking the initial snapshot. A commit during catch-up either appears on the page or triggers another read. Wakeups can coalesce because the server reads the durable change log after the last delivered cursor. Keep a checkpoint per store UUID. On reconnect, send the last processed cursor as `Last-Event-ID`. This header takes precedence over `after`.

Use the [workspace change stream](revisions.md#search-and-live-updates) to observe edits across sessions. Terminal input, approvals and process control belong to the agent host.

## Operations

| Resource | Embedded default | Server setting and default |
| --- | --- | --- |
| Catalog cache | 32 MiB | `LF_CACHE_MIB=32` |
| Signature cache | 32 MiB | `LF_SKETCH_CACHE_MIB=32` |
| Decoded archive frames | Disabled | `LF_COLD_CACHE_MIB=16` |
| Segment rotation target | 32 MiB | `LF_SEGMENT_MIB=32` |

These settings exclude request buffers, decoded JSON, index construction, filesystem cache and model inference. Limit concurrent callers as well as cache sizes. A segment can overshoot its target by one commit group.

The server admits up to 32 request handlers, eight uploads and two searches. It allows four blocking reads. With an archive configured, up to three can load full bodies, leaving a slot for catalog reads. The server write queue holds 32 jobs. The 512 live stream slots have their own limit. Back off on HTTP 503.

When configured, `archive_one` checks a sealed segment, uploads it outside the writer lock, commits the archive boundary and then removes the local copy. Reads of adjacent archived frames can share one range request covering up to 32 frames, 1 MiB compressed and 4 MiB decoded. A larger frame is fetched alone. The catalog stays on durable local storage. Protect it along with segment files, archive objects and backups. Snippets, keywords and vectors can reveal sensitive data.

### Catalog format

`lf work.lfdb stats` reports the catalog layout in `version` and whether a conversion is available in `upgrade_available`. The initial release uses version 1. The high bit of the manifest byte distinguishes this layout from untagged encodings. The engine checks the complete byte before opening the store. Only the low seven bits appear in `version`. Use the upgrade flag when deciding whether to [convert a stopped copy](operations.md#catalog-maintenance-and-rollback). An unrecognized layout fails closed.

The [converter](../crates/linkedflow/src/storage/migrate.rs) checks the store identity when pinned. It converts tuple posting keys and ages, reuses compatible runs, preserves pending work and moves inline snippets for recent events into the per-session cache. It switches tables and manifest together in a single redb transaction. It leaves bodies, vector pages, session order and cursors in place.

`posting_trees` counts all body trees and `packed_trees` counts the packed subset. `postings` counts logical lists in both forms. For a local store, `lf work.lfdb compact` packs eligible runs and reclaims free catalog pages and `lf work.lfdb verify` checks integrity. For backup, restore and stores with archived segments, follow [the operations guide](operations.md).
