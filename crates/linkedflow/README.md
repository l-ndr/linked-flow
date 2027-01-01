# LinkedFlow

An embedded Rust database for conversations. Store immutable event bodies, patch metadata, repair gaps and fork at an earlier revision. Search with keywords, quoted phrases, 384-dimensional embeddings or a combination of the two.

## Command line

With Rust 1.98+ and a C toolchain, run `cargo install --locked --git https://github.com/l-ndr/linked-flow linkedflow`. The crate installs both `linkedflow` and `lf`. Select `--bin linkedflow` if you need to keep an existing `lf` command.

```sh
lf work.lfdb init
sid=$(lf work.lfdb new "Investigate a timeout")
echo '{"kind":"user","body":"Check the retry policy"}' | lf work.lfdb append "$sid"
lf work.lfdb search retry
linkedflow work.lfdb show "$sid"
lf work.lfdb context "$sid" 8192
```

`init` needs an unused path. One process owns the database directory at a time. The package includes no server, browser or model runtime.

`context` selects a contiguous suffix of the session, oldest first. Supply a per-event `meta.tokenCount` for your tokenizer. Missing counts use a byte estimate. Clients can raise or lower the default of 400,000 tokens per request. Byte and entity limits also apply.

Use `lf work.lfdb space` to inspect disk usage and `lf work.lfdb maintain` to pack keyword trees and reclaim catalog pages while the store is offline. To combine small transcript frames, `lf SOURCE.lfdb repack NEW.lfdb` creates a verified local copy with a new UUID. It requires every segment on local disk.

## Rust

```rust
use linkedflow::{Engine, Search};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let db = Engine::open_existing("work.lfdb")?;
    let hits = db.search(&Search { q: "retry".into(), ..Default::default() })?;
    println!("{hits}");
    Ok(())
}
```

Use `Engine::open` to create a store with the default model ID `external-384`. `Engine::open_existing` adopts the stored model ID, including the CLI default `sentence-transformers/all-MiniLM-L6-v2`. Generate embeddings in the caller. Omit `vector_candidates` for exhaustive scoring of stored int8 vectors. A budget such as `Some(1024)` allows approximate retrieval.

Share one handle across threads. Concurrent writes can share a durable commit. Check both the storage result and each command result from `write_group`. If you use `write_group_deferred`, run `index_pending` on your worker or call `flush_text_index`. On your background worker, call `compact_postings` until it returns false at startup and after new writes. Each call packs one closed keyword tree or merges a bounded group of sealed trees. Normal keyword and hybrid searches wait for indexing. `search_indexed` can return partial matches and includes progress.

## Storage and trust

Apply authorization in the caller. Scope filters select data. They grant no isolation. Protect the catalog, segments and snapshots as sensitive data. A preview can be empty even for a search hit. Use `Engine::entity` to fetch its full body.

Back up a store before opening it with a different build. If `stats` reports `upgrade_available: true` or opening requires conversion, run `lf COPY.lfdb upgrade` on a stopped copy. Restore only trusted snapshots and set expansion limits with `Engine::restore_with_limits`. See [recovery](https://github.com/l-ndr/linked-flow/blob/main/docs/operations.md), [editing and filtering](https://github.com/l-ndr/linked-flow/blob/main/docs/revisions.md) and [storage and search](https://github.com/l-ndr/linked-flow/blob/main/docs/engine.md).
