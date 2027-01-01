//! Embeddings are stored once as int8 values with an inverse norm, keyed by
//! time and sequence. Sign signatures in cached pages shortlist candidates
//! when a query sets a budget. Otherwise every eligible vector is scored.

use crate::{
    engine::Engine,
    model::{DIM, Fault, Record, require},
    read,
    search::filter,
    storage::{EVENTS, IDS, PENDING, SKETCHES, VECTORS, log, pack, unpack},
};
use anyhow::{Context, Result, ensure};
use redb::{
    ReadTransaction, ReadableDatabase, ReadableTable, ReadableTableMetadata, WriteTransaction,
};
use serde_json::Value;
use std::{
    cmp::Reverse,
    collections::{BTreeMap, BinaryHeap},
    sync::atomic::{AtomicBool, Ordering},
};
use uuid::Uuid;

// Symmetric int8 quantization with an inverse norm prefix. The hot loop uses
// fixed-size, independent integer lanes and requires no float allocations.
pub(crate) fn quantize(v: &[f32]) -> Result<Vec<u8>> {
    require(
        v.len() == DIM && v.iter().all(|x| x.is_finite() && x.abs() < 1e20),
        "expected 384 finite coordinates",
    )?;
    let max = v.iter().fold(0f32, |m, x| m.max(x.abs()));
    require(max > 1e-8, "zero vector")?;
    let mut bytes = vec![0; DIM + 4];
    let mut norm = 0;
    for (b, x) in bytes[4..].iter_mut().zip(v) {
        let q = (127. * x / max).round() as i8;
        norm += i32::from(q) * i32::from(q);
        *b = q as u8;
    }
    bytes[..4].copy_from_slice(&(norm as f32).sqrt().recip().to_le_bytes());
    Ok(bytes)
}
fn inv(v: &[u8]) -> f32 {
    f32::from_le_bytes(v[..4].try_into().unwrap())
}
pub(crate) fn restore(v: &[u8]) -> Result<Vec<f32>> {
    ensure!(v.len() == DIM + 4, "invalid vector");
    Ok(v[4..].iter().map(|x| (*x as i8) as f32 * inv(v)).collect())
}
// 48 sign bytes + 8-byte timestamp + 8-byte sequence, exactly one 64-byte
// cache line of data per row. The pages are appended independently of body I/O.
const ROWS: usize = 60;
const PAGE: usize = ROWS * 64;
mod dot;
#[cfg(target_arch = "x86_64")]
mod lookup;
fn weight(x: u8) -> u8 {
    ((x as i8).unsigned_abs().saturating_add(4) / 8).min(15)
}
fn transposed() -> bool {
    #[cfg(target_arch = "x86_64")]
    {
        std::is_x86_feature_detected!("avx2")
    }
    #[cfg(not(target_arch = "x86_64"))]
    {
        false
    }
}
fn sketch(v: &[u8]) -> [u8; 48] {
    let mut out = [0; 48];
    for (i, x) in v[4..].iter().enumerate() {
        out[i / 8] |= (x >> 7) << (i % 8)
    }
    out
}

pub(crate) fn verify_vector(bytes: &[u8]) -> Result<()> {
    ensure!(bytes.len() == DIM + 4, "invalid indexed vector");
    let norm = bytes[4..]
        .iter()
        .map(|&x| i32::from(x as i8).pow(2))
        .sum::<i32>();
    ensure!(
        norm > 0 && inv(bytes) == (norm as f32).sqrt().recip(),
        "invalid vector norm"
    );
    Ok(())
}

// Verification reads persisted pages directly, never the search cache.
pub(crate) fn verify_sketches(tx: &ReadTransaction, count: u64) -> Result<()> {
    let vectors = tx.open_table(VECTORS)?;
    let pages = tx.open_table(SKETCHES)?;
    let mut remaining = count;
    for (i, page) in pages.iter()?.enumerate() {
        let (key, data) = page?;
        let rows = remaining.min((PAGE / 64) as u64);
        ensure!(
            key.value() == i as u64 && rows > 0 && data.value().len() == rows as usize * 64,
            "invalid sketch page"
        );
        for row in data.value().as_chunks::<64>().0 {
            let at = i64::from_le_bytes(row[..8].try_into()?);
            let seq = u64::from_le_bytes(row[8..16].try_into()?);
            let v = vectors.get((at, seq))?.context("orphan sketch")?;
            ensure!(
                v.value().len() == DIM + 4 && row[16..] == sketch(v.value()),
                "vector sketch mismatch"
            );
        }
        remaining -= rows;
    }
    ensure!(remaining == 0, "missing sketch page");
    Ok(())
}
// A sign disagreement matters more on a high-magnitude query coordinate.
// Bit-slice rounded query magnitudes once, then count weighted mismatches
// with just integer AND, XOR and popcount for each 64 coordinates.
struct QueryBits {
    sign: [u64; 6],
    masks: [[u64; 6]; 4],
}
impl QueryBits {
    fn new(v: &[u8]) -> Self {
        let mut masks = [[0u64; 6]; 4];
        for (i, x) in v[4..].iter().enumerate() {
            let w = weight(*x);
            for (bit, mask) in masks.iter_mut().enumerate() {
                mask[i / 64] |= u64::from((w >> bit) & 1) << (i % 64);
            }
        }
        let s = sketch(v);
        Self {
            sign: std::array::from_fn(|i| {
                u64::from_le_bytes(s[i * 8..i * 8 + 8].try_into().unwrap())
            }),
            masks,
        }
    }
    // Query every row with the same kernel. Generic x86-64 releases
    // otherwise emulate 24 population counts per signature in software.
    fn kernel() -> unsafe fn(&Self, &[u8; 48]) -> u32 {
        #[cfg(target_arch = "x86_64")]
        if std::arch::is_x86_feature_detected!("popcnt") {
            #[target_feature(enable = "popcnt")]
            fn native(q: &QueryBits, a: &[u8; 48]) -> u32 {
                q.distance(a)
            }
            return native;
        }
        Self::distance
    }
    #[inline(always)]
    fn distance(&self, a: &[u8; 48]) -> u32 {
        let mut n = 0;
        for (i, chunk) in a.as_chunks::<8>().0.iter().enumerate() {
            let diff = u64::from_le_bytes(*chunk) ^ self.sign[i];
            for (bit, mask) in self.masks.iter().enumerate() {
                n += (diff & mask[i]).count_ones() << bit;
            }
        }
        n
    }
}

// Keep bounds together in the directory, so rejected pages need no
// payload reads. Embeddings may be backfilled in any sequence/time order.
struct Page {
    min_seq: u64,
    max_seq: u64,
    min_at: i64,
    max_at: i64,
    data: Box<[u8; PAGE]>,
}
impl Page {
    fn new(data: &[u8]) -> Result<Self> {
        ensure!(data.len() == PAGE, "short sketch page");
        let mut page = Self {
            min_seq: u64::MAX,
            max_seq: 0,
            min_at: i64::MAX,
            max_at: i64::MIN,
            data: Box::new([0; PAGE]),
        };
        for row in data.as_chunks::<64>().0 {
            let at = i64::from_le_bytes(row[..8].try_into()?);
            let seq = u64::from_le_bytes(row[8..16].try_into()?);
            page.min_seq = page.min_seq.min(seq);
            page.max_seq = page.max_seq.max(seq);
            page.min_at = page.min_at.min(at);
            page.max_at = page.max_at.max(at);
        }
        if transposed() {
            #[cfg(target_arch = "x86_64")]
            lookup::transpose(data, &mut page.data);
        } else {
            page.data.copy_from_slice(data)
        }
        Ok(page)
    }
}

// Cache only immutable, full pages. An old reader may see a cache built
// by a newer reader, so always exclude the last page in *this* snapshot.
// Never keep redb guards or cache partially filled pages across snapshots.
pub(crate) struct Cache {
    pages: parking_lot::RwLock<Vec<Page>>,
    cap: usize,
    reverse: AtomicBool,
}
impl Cache {
    pub fn new(bytes: usize) -> Self {
        Self {
            pages: Default::default(),
            cap: bytes / (PAGE + size_of::<Page>()),
            reverse: AtomicBool::new(false),
        }
    }
    fn scan_newest_first(
        &self,
        tx: &ReadTransaction,
        before: i64,
        plan: &filter::Plan,
        mut visit: impl FnMut(&[u8], bool, bool) -> Result<()>,
    ) -> Result<()> {
        let table = tx.open_table(SKETCHES)?;
        let n = (table.len()?.saturating_sub(1) as usize).min(self.cap);
        if self.pages.read().len() < n {
            let mut pages = self.pages.write();
            if pages.capacity() < n {
                let target = n.max(2 * pages.capacity()).min(self.cap);
                let len = pages.len();
                pages.reserve_exact(target - len);
            }
            while pages.len() < n {
                let b = table
                    .get(pages.len() as u64)?
                    .context("missing sketch page")?;
                pages.push(Page::new(b.value())?);
            }
        }
        for entry in table.range(n as u64..)?.rev() {
            let entry = entry?;
            let raw = entry.1.value();
            ensure!(
                !raw.is_empty() && raw.len() <= PAGE && raw.len().is_multiple_of(64),
                "invalid sketch page"
            );
            visit(raw, false, false)?;
        }
        for page in self.pages.read()[..n].iter().rev() {
            if page.min_at >= before {
                continue;
            }
            let whole = match plan.coverage(page.min_seq, page.max_seq) {
                filter::Coverage::Empty => continue,
                filter::Coverage::All => page.max_at < before,
                filter::Coverage::Partial => false,
            };
            visit(page.data.as_slice(), whole, transposed())?;
        }
        Ok(())
    }
}
pub(crate) fn insert(tx: &WriteTransaction, rows: Vec<(i64, u64, Vec<u8>)>) -> Result<()> {
    if rows.is_empty() {
        return Ok(());
    }
    let mut vectors = tx.open_table(VECTORS)?;
    let mut pages = tx.open_table(SKETCHES)?;
    let (mut page_id, mut page) = match pages.last()? {
        Some((id, b)) => (id.value(), b.value().to_vec()),
        None => (0, Vec::with_capacity(PAGE)),
    };
    for (at, seq, bytes) in rows {
        vectors.insert((at, seq), bytes.as_slice())?;
        if page.len() >= PAGE {
            pages.insert(page_id, page.as_slice())?;
            page_id += 1;
            page.clear();
        }
        page.extend_from_slice(&at.to_le_bytes());
        page.extend_from_slice(&seq.to_le_bytes());
        page.extend_from_slice(&sketch(&bytes));
    }
    pages.insert(page_id, page.as_slice())?;
    Ok(())
}

pub(crate) fn nearest(
    cache: &Cache,
    tx: &ReadTransaction,
    v: &[u8],
    before: i64,
    budget: Option<usize>,
    window: usize,
    plan: &filter::Plan,
) -> Result<Vec<(i64, u64, u32)>> {
    ensure!(v.len() == DIM + 4, "invalid quantized query");
    let kernel = dot::select();
    let left: &[u8; DIM] = v[4..].try_into()?;
    let vectors = tx.open_table(VECTORS)?;
    let mut nearest = BinaryHeap::new();
    let mut consider = |at, seq, vec: &[u8]| -> Result<()> {
        ensure!(vec.len() == DIM + 4, "invalid vector");
        // SAFETY: select checks CPU support before returning the kernel.
        let raw = unsafe { kernel(left, vec[4..].try_into()?) };
        let cos = (raw as f32 * inv(v) * inv(vec)).min(1.0);
        if cos > 0. {
            let hit = Reverse((cos.to_bits(), at, seq));
            if nearest.len() < window {
                nearest.push(hit)
            } else if hit < *nearest.peek().unwrap() {
                *nearest.peek_mut().unwrap() = hit;
            }
        }
        Ok(())
    };
    let mut allowed = plan.membership();
    if let Some(seqs) = &plan.small {
        let events = tx.open_table(EVENTS)?;
        let mut keys = Vec::with_capacity(seqs.len());
        let mut collect = |seq, bytes: &[u8]| -> Result<()> {
            // Postcard can lend the UTF-8 fields directly from this guard.
            let row: Record<&str> = postcard::from_bytes(bytes)?;
            if row.vector && row.at < before {
                keys.push((row.at, seq));
            }
            Ok(())
        };
        // Session scopes frequently consist of long sequence runs. Avoid
        // a fresh root-to-leaf search for each row in the same run.
        for run in seqs.chunk_by(|a, b| a.checked_add(1) == Some(*b)) {
            if run.len() < 4 {
                for &seq in run {
                    collect(
                        seq,
                        events.get(seq)?.context("missing vector record")?.value(),
                    )?;
                }
            } else {
                let mut rows = events.range(run[0]..=*run.last().unwrap())?;
                for &seq in run {
                    let (key, data) = rows.next().context("missing vector record")??;
                    ensure!(seq == key.value(), "missing vector record");
                    collect(seq, data.value())?;
                }
            }
        }
        keys.sort_unstable();
        for run in keys.chunk_by(|a, b| a.1.checked_add(1) == Some(b.1)) {
            let mut matched = 0;
            if run.len() >= 4 {
                // Physical order is (timestamp, sequence). An interleaved
                // import can break a run. Stop immediately rather than scan
                // a potentially unbounded time interval.
                let mut rows = vectors.range(run[0]..=*run.last().unwrap())?;
                for &key in run {
                    let (k, data) = rows.next().context("missing vector")??;
                    if k.value() != key {
                        break;
                    }
                    consider(key.0, key.1, data.value())?;
                    matched += 1;
                }
            }
            for &(at, seq) in &run[matched..] {
                consider(
                    at,
                    seq,
                    vectors.get((at, seq))?.context("missing vector")?.value(),
                )?;
            }
        }
    } else if let Some(n) = budget {
        let signature = QueryBits::new(v);
        let distance = QueryBits::kernel();
        // Amortize selection over blocks of n. The cutoff includes both
        // tie breakers and can only improve as more signatures arrive.
        let mut candidates = Vec::with_capacity(2 * n);
        let mut cutoff = (u32::MAX, Reverse(i64::MIN), Reverse(0));
        #[cfg(target_arch = "x86_64")]
        let lut = transposed().then(|| lookup::Lookup::new(v));
        // Most streams append in time order. Visit recent signatures first
        // to avoid churn on ties. Still compare every eligible key,
        // including vectors enriched out of timestamp order.
        cache.scan_newest_first(tx, before, plan, |bytes, whole, packed| {
            #[cfg(target_arch = "x86_64")]
            let scores = if packed {
                // SAFETY: only AVX2 machines construct transposed pages.
                Some(unsafe { lut.as_ref().unwrap().scores(bytes.try_into()?) })
            } else {
                None
            };
            let (keys, width) = if packed {
                (&bytes[..ROWS * 16], 16)
            } else {
                (bytes, 64)
            };
            for (_i, row) in keys.chunks_exact(width).enumerate().rev() {
                let at = i64::from_le_bytes(row[..8].try_into()?);
                let seq = u64::from_le_bytes(row[8..16].try_into()?);
                if !whole && (at >= before || !allowed(seq)) {
                    continue;
                }
                let score = || -> Result<u32> {
                    #[cfg(target_arch = "x86_64")]
                    if let Some(scores) = &scores {
                        return Ok(u32::from(scores[_i]));
                    }
                    // SAFETY: kernel checks CPU support once before the scan.
                    Ok(unsafe { distance(&signature, row[16..].try_into()?) })
                };
                let d = score()?;
                let key = (d, Reverse(at), Reverse(seq));
                if key < cutoff {
                    candidates.push(key);
                    if candidates.len() == 2 * n {
                        cutoff = *candidates.select_nth_unstable(n - 1).1;
                        candidates.truncate(n);
                    }
                }
            }
            Ok(())
        })?;
        if candidates.len() > n {
            candidates.select_nth_unstable(n);
            candidates.truncate(n);
        }
        // Fetch in physical key order instead of nearest-neighbor order.
        let mut keys = candidates
            .into_iter()
            .map(|(_, Reverse(t), Reverse(s))| (t, s))
            .collect::<Vec<_>>();
        keys.sort_unstable();
        for key in keys {
            consider(
                key.0,
                key.1,
                vectors.get(key)?.context("invalid sketch")?.value(),
            )?
        }
    } else {
        // When vectors exceed the page cache, a scan from the same end
        // can evict every resident page just before reuse. Alternate ends.
        // Concurrent readers share only this hint. The heap orders ties
        // by timestamp and sequence, independently of traversal order.
        let reverse = cache.reverse.fetch_xor(true, Ordering::Relaxed);
        let mut rows = vectors.range(..(before, 0))?;
        while let Some(item) = if reverse {
            rows.next_back()
        } else {
            rows.next()
        } {
            let (key, bytes) = item?;
            let (at, seq) = key.value();
            if allowed(seq) {
                consider(at, seq, bytes.value())?;
            }
        }
    }
    Ok(nearest
        .into_iter()
        .map(|Reverse((score, at, seq))| (at, seq, score))
        .collect())
}

/// Text and identity for an external encoder. The text is limited to 4,096 characters.
#[derive(Debug)]
pub struct EmbeddingInput {
    /// The entity to pass back with its vector.
    pub id: Uuid,
    /// What to encode.
    pub text: String,
}

impl Engine {
    /// Model identifier selected when the store was created.
    pub fn embedding_model(&self) -> &str {
        &self.model
    }
    /// Read up to 100 queued inputs without reserving them. Submit the resulting
    /// vectors with [`Self::add_embeddings`] to remove those inputs from the queue.
    pub fn pending_embeddings(&self, limit: usize) -> Result<Vec<EmbeddingInput>> {
        require((1..=100).contains(&limit), "invalid embedding limit")?;
        let records = {
            let tx = self.db.begin_read()?;
            let queue = tx.open_table(PENDING)?;
            queue
                .iter()?
                .take(limit)
                .map(|pair| read::record(&tx, pair?.0.value()))
                .collect::<Result<Vec<_>>>()?
        };
        let mut reader = log::Reader::default();
        let mut batch = Vec::with_capacity(records.len());
        let mut records = records.into_iter();
        while let Some(row) = records.next() {
            let following = records.as_slice().iter().map(|r| r.loc);
            let data = reader.page_body(&self.log, row.loc, following)?;
            let body = &data[0];
            let text = body
                .get("text")
                .and_then(Value::as_str)
                .or_else(|| body.as_str())
                .map(str::to_string)
                .unwrap_or_else(|| body.to_string());
            batch.push(EmbeddingInput {
                id: row.id,
                text: text.chars().take(4096).collect(),
            });
        }
        Ok(batch)
    }
    /// Immutable enrichment: a retry cannot overwrite an existing vector.
    pub fn add_embeddings(&self, model: &str, items: Vec<(Uuid, Vec<f32>)>) -> Result<usize> {
        require(model == self.model, "embedding model mismatch")?;
        require((1..=100).contains(&items.len()), "invalid vector batch")?;
        let mut w = self.writer.lock();
        w.ready()?;
        let tx = self.db.begin_write()?;
        let mut updates = BTreeMap::new();
        {
            let mut pending = tx.open_table(PENDING)?;
            let ids = tx.open_table(IDS)?;
            let mut events = tx.open_table(EVENTS)?;
            for (id, v) in items {
                let seq = ids
                    .get(id.as_u128())?
                    .ok_or(Fault::Missing("entity"))?
                    .value();
                let mut row: Record = unpack(events.get(seq)?.context("missing entity")?.value())?;
                if row.vector {
                    continue;
                }
                row.vector = true;
                updates.insert(seq, (row.at, seq, quantize(&v)?));
                events.insert(seq, pack(&row)?.as_slice())?;
                pending.remove(seq)?;
            }
        }
        let n = updates.len();
        if n != 0 {
            insert(&tx, updates.into_values().collect())?;
            w.commit(tx)?;
        }
        Ok(n)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        Batch, Directory, Event, Options, Search, State, Write, model::date, session::metadata,
    };
    use serde_json::json;
    use std::sync::Arc;

    #[test]
    fn scoped_vector_runs_match_exact_scan_with_interleaved_timestamps() -> Result<()> {
        let root = tempfile::tempdir()?;
        let db = Engine::open(root.path())?;
        for (owner, offset) in [("target", 0), ("other", 5)] {
            let session = db.write(Write::Start(serde_json::from_value(
                json!({"title":"range","ownerId":owner}),
            )?))?;
            let id = serde_json::from_value(session["id"].clone())?;
            // Consecutive sequence IDs need not be consecutive in VECTORS.
            // Include timestamp ties, missing vectors and a short final run.
            let entities = (0..24)
                .map(|i| Event {
                    id: Uuid::new_v4(),
                    kind: "message".into(),
                    state: State::Idle,
                    body: json!("café"),
                    meta: json!({}),
                    added_at: Some(date(1_000_000 + offset + 10 * (i / 2))),
                    embedding: (!matches!(i, 10 | 21)).then(|| {
                        let mut v = vec![1.; DIM];
                        v[0] = (i % 4) as f32;
                        v
                    }),
                })
                .collect();
            db.write(Write::Append(
                id,
                Batch {
                    expected_head: None,
                    entities,
                    embedding_model: None,
                },
            ))?;
        }
        let tx = db.db.begin_read()?;
        let q = Search {
            owner_id: Some("target".into()),
            ..Default::default()
        };
        let query = quantize(&vec![1.; DIM])?;
        for before in [1_000_000, 1_000_020, 1_000_050, i64::MAX] {
            for window in [1, 8, 32] {
                let mut plan = filter::Plan::new(&tx, &q, &[])?;
                assert_eq!(plan.small.as_ref().unwrap().len(), 24);
                let mut direct =
                    nearest(&db.sketches, &tx, &query, before, Some(1), window, &plan)?;
                direct.sort_unstable();
                plan.small = None;
                // These are heap entries before fusion and ranking. Compare
                // every score, sequence and timestamp in both scan directions.
                for _ in 0..2 {
                    let mut scan = nearest(&db.sketches, &tx, &query, before, None, window, &plan)?;
                    scan.sort_unstable();
                    assert_eq!(direct, scan);
                }
            }
        }
        Ok(())
    }

    #[test]
    fn archived_embedding_backfill_reads_a_contiguous_batch_once() -> Result<()> {
        let root = tempfile::tempdir()?;
        let db = Engine::with_options(
            root.path().join("hot"),
            Options {
                archive: Some(Arc::new(Directory(root.path().join("cold")))),
                ..Default::default()
            },
        )?;
        let session = db.write(Write::Start(serde_json::from_value(
            json!({"title":"pending"}),
        )?))?;
        let id = serde_json::from_value(session["id"].clone())?;
        let mut head = None;
        for i in 1..=16 {
            let next = Uuid::from_u128(i);
            db.write(Write::Append(id, serde_json::from_value(json!({
                "expectedHead":head,"entities":[{"id":next,"kind":"message","body":format!("row {i}")}]
            }))?))?;
            head = Some(next);
        }
        assert!(db.archive_one(std::time::Duration::ZERO)?);
        let pending = db.pending_embeddings(16)?;
        assert_eq!(pending.len(), 16);
        for (i, row) in pending.iter().enumerate() {
            assert_eq!(row.text, format!("row {}", i + 1));
        }
        assert_eq!(db.stats()?["cold"]["range_requests"], 1);
        Ok(())
    }

    #[test]
    fn page_bounds_cover_unsorted_enrichment_and_strict_time_cutoffs() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let db = Engine::open(tmp.path())?;
        let query = quantize(&[1.; DIM])?;
        let tx = db.db.begin_write()?;
        // Four full pages and one tail. The sole eligible row in the
        // third page has a sequence far outside its neighbors' range.
        insert(
            &tx,
            (1..=241)
                .map(|i| {
                    let at = if i == 88 || i >= 181 { 80 } else { 10 };
                    (at, if i == 150 { 999 } else { i }, query.clone())
                })
                .collect(),
        )?;
        let key = metadata::key("selected", &json!(true)).unwrap();
        let mut bytes = Vec::new();
        (61..=120)
            .chain(181..=240)
            .chain([999])
            .collect::<roaring::RoaringBitmap>()
            .serialize_into(&mut bytes)?;
        tx.open_table(metadata::FIELDS)?
            .insert((key.as_slice(), 0), bytes.as_slice())?;
        tx.commit()?;
        let tx = db.db.begin_read()?;
        let mut plan = filter::Plan::new(&tx, &Search::default(), &[key])?;
        plan.small = None;
        for (before, expected) in [
            (10, vec![false]),
            (80, vec![false, false, false]),
            (81, vec![false, true, false, true]),
        ] {
            let mut visited = Vec::new();
            db.sketches
                .scan_newest_first(&tx, before, &plan, |_, whole, _| {
                    visited.push(whole);
                    Ok(())
                })?;
            assert_eq!(visited, expected);
            let scan = |cache| nearest(cache, &tx, &query, before, Some(200), 200, &plan);
            assert_eq!(scan(&db.sketches)?, scan(&Cache::new(0))?);
        }
        Ok(())
    }

    #[test]
    fn cached_sketches_respect_snapshots_and_partial_pages() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let db = Engine::open(tmp.path())?;
        let add = |start: u64, end: u64| -> Result<()> {
            let tx = db.db.begin_write()?;
            insert(
                &tx,
                (start..end)
                    .map(|i| {
                        let mut v = vec![1.; DIM];
                        v[(i % DIM as u64) as usize] = -1.;
                        (1, i, quantize(&v).unwrap())
                    })
                    .collect(),
            )?;
            tx.commit()?;
            Ok(())
        };
        add(1, 72)?;
        let older = db.db.begin_read()?;
        add(72, 195)?;
        let newer = db.db.begin_read()?;
        let per_page = PAGE + size_of::<Page>();
        for cap in [0, PAGE, per_page, per_page * 3] {
            let cache = Cache::new(cap);
            for (tx, count) in [(&newer, 194), (&older, 71), (&newer, 194)] {
                let mut seqs = vec![];
                cache.scan_newest_first(
                    tx,
                    i64::MAX,
                    &filter::Plan::default(),
                    |b, _, packed| {
                        let (keys, width) = if packed {
                            (&b[..ROWS * 16], 16)
                        } else {
                            (b, 64)
                        };
                        for row in keys.chunks_exact(width).rev() {
                            seqs.push(u64::from_le_bytes(row[8..16].try_into()?));
                        }
                        Ok(())
                    },
                )?;
                assert_eq!(seqs, (1..=count).rev().collect::<Vec<_>>());
                let mut probe = vec![1.; DIM];
                probe[63] = -1.;
                assert_eq!(
                    nearest(
                        &cache,
                        tx,
                        &quantize(&probe)?,
                        2,
                        Some(1),
                        1,
                        &filter::Plan::default()
                    )?[0]
                        .1,
                    63
                );
            }
            let pages = cache.pages.read();
            assert_eq!(pages.len(), (cap / per_page).min(3));
            assert!(pages.capacity() * size_of::<Page>() + pages.len() * PAGE <= cap);
        }
        Ok(())
    }
}
