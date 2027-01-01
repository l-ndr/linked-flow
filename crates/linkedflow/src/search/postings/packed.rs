//! Sealed body runs. The empty key holds the list count and a shared batch
//! directory. All other keys are the first original key of a compressed
//! block. Neither the mutable metadata index nor the event log is rewritten.
mod directory;
mod merge;
use super::{Batches, Guard, Lexicon, RUNS, name, parse};
use crate::{Engine, read, search::indexing::QUEUE};
use anyhow::{Context, Result, ensure};
use directory::Directory;
use lru::LruCache;
pub(crate) use merge::verify;
use parking_lot::Mutex;
use redb::{
    ReadOnlyTable, ReadableDatabase, ReadableTable, ReadableTableMetadata, WriteTransaction,
};
use std::{cell::RefCell, collections::HashMap, sync::Arc};

type Table = ReadOnlyTable<&'static [u8], &'static [u8]>;
type Batch = (i64, u64);
pub(super) const HEADER: &[u8] = &[];
const BLOCK: usize = 5 << 10;
const TARGET_LIMIT: usize = 10_000;
const MAX_BLOCK: usize = 16 << 20;
const MAX_RUN: usize = 16 << 20;

const MAX_LISTS: usize = 512 << 10;

// Derive all probes from the same stable checksum on every architecture.
// Four bits per list leave more room per distinct term in dense runs.
fn probes(term: &[u8], bytes: usize) -> impl Iterator<Item = (usize, u8)> {
    let hash = crc32fast::hash(term);
    let step = hash.rotate_right(15) | 1;
    (0..4u32).map(move |i| {
        let bit = hash.wrapping_add(i.wrapping_mul(step)) as usize % (bytes * 8);
        (bit >> 3, 1 << (bit & 7))
    })
}

fn may_contain(header: &[u8], count: u64, term: &str) -> bool {
    let filter = &header[8..8 + (count as usize).div_ceil(2)];
    probes(term.as_bytes(), filter.len()).all(|(i, mask)| filter[i] & mask != 0)
}

fn split_key(key: &[u8], start: u64) -> Result<(&[u8], Batch)> {
    let n = key.iter().position(|&b| b == 0).context("invalid term")?;
    ensure!(n > 0 && str::from_utf8(&key[..n]).is_ok(), "invalid term");
    Ok((&key[..n], parse(&key[n + 1..], start)?))
}

#[derive(Default)]
struct Builder {
    directory: Vec<u8>,
    batches: HashMap<(Batch, u8, u64), u32>,
    blocks: Vec<(Vec<u8>, Box<[u8]>)>,
    fence: Vec<u8>,
    block: Vec<u8>,
    term: Vec<u8>,
    lists: Vec<u8>,
    size: usize,
    target: usize,
    retry: Option<zstd::bulk::Compressor<'static>>,
}

impl Builder {
    fn publish(self, tx: &WriteTransaction, first: u64) -> Result<()> {
        let label = name(first);
        let def = Lexicon::new(&label);
        ensure!(tx.delete_table(def)?, "missing posting run");
        let mut packed = tx.open_table(def)?;
        packed.insert(HEADER, self.directory.as_slice())?;
        for (key, value) in self.blocks {
            packed.insert(key.as_slice(), value.as_ref())?;
        }
        drop(packed);
        Ok(())
    }

    fn flush_term(&mut self) -> Result<()> {
        if !self.lists.is_empty() {
            postcard::to_io(&(&self.term, &self.lists), &mut self.block)?;
            self.lists.clear();
            self.term.clear();
        }
        Ok(())
    }

    fn flush(&mut self, encoder: &mut zstd::bulk::Compressor<'_>) -> Result<()> {
        self.flush_term()?;
        if !self.block.is_empty() {
            ensure!(self.block.len() <= MAX_BLOCK, "oversized posting block");
            let mut bytes = encoder.compress(&self.block)?;
            // A single redb leaf needs a four-byte header and two offsets.
            // Spend extra CPU only when a block would spill onto another page.
            if bytes.len() + self.fence.len() + 12 > 4096 && self.block.len() <= 2 * TARGET_LIMIT {
                let retry = match &mut self.retry {
                    Some(c) => c,
                    None => self.retry.insert(zstd::bulk::Compressor::new(10)?),
                };
                let smaller = retry.compress(&self.block)?;
                if smaller.len() < bytes.len() {
                    bytes = smaller;
                }
            }
            // Predict the next block's compression ratio. Keep headroom
            // below 4 KiB so slight variation rarely costs a second page.
            let next =
                (self.block.len().saturating_mul(3650) / bytes.len()).clamp(3200, TARGET_LIMIT);
            self.target = (3 * next + self.target) / 4;
            self.size += bytes.len() + self.fence.len();
            // Zstd reserves the worst-case *uncompressed* capacity. Only
            // the compressed bytes need to survive until publication.
            self.blocks
                .push((std::mem::take(&mut self.fence), bytes.into_boxed_slice()));
            self.block.clear();
        }
        Ok(())
    }

    fn prepare(table: &Table, start: u64) -> Result<Option<Self>> {
        let count = table.len()?;
        // Older catalogs and deferred index drains can contain oversized
        // runs. Leave those readable in their original representation.
        if count == 0 || count > MAX_LISTS as u64 {
            return Ok(None);
        }
        let mut out = Self::new(count as usize);
        let mut encoder = zstd::bulk::Compressor::new(3)?;
        for row in table.iter()? {
            let (key, value) = row?;
            if !out.push(key.value(), value.value(), start, &mut encoder)? {
                return Ok(None);
            }
        }
        out.finish(&mut encoder, false)
    }

    fn new(count: usize) -> Self {
        let mut directory = vec![0; 8 + count.div_ceil(2)];
        directory[..8].copy_from_slice(&(count as u64).to_le_bytes());
        Self {
            directory,
            target: BLOCK,
            ..Self::default()
        }
    }

    fn push(
        &mut self,
        key: &[u8],
        value: &[u8],
        start: u64,
        encoder: &mut zstd::bulk::Compressor<'_>,
    ) -> Result<bool> {
        let (term, batch) = split_key(key, start)?;
        if self.block.len() + self.lists.len() >= self.target {
            self.flush(encoder)?;
            if self.size + self.directory.len() > MAX_RUN {
                return Ok(false);
            }
        }
        if self.fence.is_empty() {
            self.fence.extend_from_slice(key)
        }
        if term != self.term {
            self.flush_term()?;
            self.term.extend_from_slice(term);
            for (i, mask) in probes(term, self.directory.len() - 8) {
                self.directory[8 + i] |= mask;
            }
        }
        // Postcard list with one document and one position. Factor
        // the document and its repeated age out of the term stream.
        let single = if let Some(row) = value.strip_prefix(&[1]) {
            let ((doc, age, n), pos) = postcard::take_from_bytes::<(u8, u64, u8)>(row)?;
            (n == 1).then_some((doc, age, pos))
        } else {
            None
        };
        let (doc, age, _) = single.unwrap_or_default();
        let next = self.batches.len() as u32;
        let id = *self.batches.entry((batch, doc, age)).or_insert(next);
        if let Some((_, _, pos)) = single {
            postcard::to_io(&(id * 2 + 1), &mut self.lists)?;
            self.lists.extend_from_slice(pos);
        } else {
            postcard::to_io(&(id * 2, value), &mut self.lists)?;
        }
        Ok(true)
    }

    fn finish(
        mut self,
        encoder: &mut zstd::bulk::Compressor<'_>,
        merged: bool,
    ) -> Result<Option<Self>> {
        self.flush(encoder)?;
        directory::encode(&mut self.directory, &self.batches, merged)?;
        if self.size + self.directory.len() > MAX_RUN {
            return Ok(None);
        }
        // Drop packing scratch before taking the writer lock.
        self.retry = None;
        drop(std::mem::take(&mut self.batches));
        Ok(Some(self))
    }
}

impl Engine {
    /// Pack one run or merge a bounded group of sealed runs. Call from a background thread
    /// until this returns false, then wait for new writes. No transcript I/O.
    /// Older catalogs must explicitly opt in with an offline upgrade.
    pub fn compact_postings(&self) -> Result<bool> {
        if self.pack_next(false)? {
            return Ok(true);
        }
        self.merge_next(false)
    }

    // Exclusive access allows a final block of immutable entries to be
    // sealed even without a successor. The next append starts a new run.
    pub(crate) fn pack_runs(&mut self) -> Result<usize> {
        let mut n = 0;
        while self.pack_next(true)? {
            n += 1;
        }
        self.indexing.packing.get_mut().1 = 0;
        while self.merge_next(true)? {
            n += 1;
        }
        Ok(n)
    }

    fn pack_next(&self, offline: bool) -> Result<bool> {
        let mut state = self.indexing.packing.lock();
        let (cursor, merge_cursor) = &mut *state;
        let tx = self.db.begin_read()?;
        if !read::manifest(&tx)?.supports_packing() {
            return Ok(false);
        }
        let runs = tx.open_table(RUNS)?;
        // Short-lived mirrors reopen for each group. Packing proceeds in
        // sequence order and stops at a pending batch, so a packed run
        // proves every earlier run was already processed. Probe the tail
        // first and fall back to the normal scan for a long backlog.
        if *cursor == 0 && runs.len()? > 1 {
            for row in runs.iter()?.rev().take(8) {
                let start = row?.0.value();
                if tx
                    .open_table(Lexicon::new(&name(start)))?
                    .get(HEADER)?
                    .is_some()
                {
                    *cursor = start;
                    break;
                }
            }
        }
        // A backlog needs a full pass even when the worker seals enough
        // new runs to cover the entire tail before the next merge.
        if *cursor == 0 && *merge_cursor == 0 {
            *merge_cursor = 1;
        }
        let mut starts = runs.range(*cursor..)?.map(|item| item.map(|r| r.0.value()));
        let Some(mut end) = starts.next().transpose()? else {
            return Ok(false);
        };
        loop {
            let first = end;
            let next = starts.next().transpose()?;
            if next.is_none() && !offline {
                break;
            }
            end = next.unwrap_or(u64::MAX);
            let table = tx.open_table(Lexicon::new(&name(first)))?;
            if next.is_none() && (table.len()? < 4096 || table.get(HEADER)?.is_some()) {
                break;
            }
            if table.get(HEADER)?.is_some() {
                *cursor = end;
                continue;
            }
            // A later drain could still add keys to a closed run. There is
            // no such race once every descriptor in this interval is gone.
            if tx
                .open_table(QUEUE)?
                .range(first..end)?
                .next()
                .transpose()?
                .is_some()
            {
                return Ok(false);
            }
            let Some(builder) = Builder::prepare(&table, first)? else {
                if next.is_none() {
                    break;
                }
                *cursor = end;
                continue;
            };
            drop(table);
            drop(starts);
            drop(runs);
            drop(tx);
            let mut writer = self.writer.lock();
            writer.ready()?;
            let tx = self.db.begin_write()?;
            builder.publish(&tx, first)?;
            writer.commit(tx)?;
            *cursor = next.unwrap_or(first);
            return Ok(true);
        }
        Ok(false)
    }
}

// Blocks keep the original list encoding so all ranking, filtering and
// phrase matching use the same code for mutable and sealed runs.
// Matching lists share one allocation. Common terms can have hundreds
// of short lists in the same block.
#[derive(Default)]
pub(crate) struct Entries {
    batches: Vec<(Batch, u32)>,
    bytes: Vec<u8>,
}
impl Entries {
    fn find(self: &Arc<Self>, batch: Batch) -> Option<Value<'static>> {
        self.batches
            .binary_search_by_key(&batch, |r| r.0)
            .ok()
            .map(|i| Value::Packed(self.clone(), i))
    }
    fn get(&self, index: usize) -> &[u8] {
        let start = self.batches[index].1 as usize;
        let end = self
            .batches
            .get(index + 1)
            .map_or(self.bytes.len(), |b| b.1 as usize);
        &self.bytes[start..end]
    }
}
// A merge preserves the first sequence but extends the covered interval.
// Include both endpoints so pre- and post-merge snapshots never reuse
// each other's directories or decoded lists, even on a late cache fill.
type Span = (u64, u64);
type Address = (Span, Vec<u8>, String);
type Headers = Arc<HashMap<u64, (u64, Arc<[u8]>)>>;
pub(crate) struct View {
    shared: Shared,
    headers: Headers,
    generation: u64,
}
pub(crate) struct Cache {
    remaining: usize,
    headers: Headers,
    generation: u64,
    budget: usize,
    bytes: usize,
    entries: LruCache<Address, (Arc<Entries>, usize)>,
}
impl Cache {
    pub fn new(bytes: usize) -> Shared {
        Arc::new(Mutex::new(Self {
            remaining: (bytes / 2).min(16 << 20),
            headers: Default::default(),
            generation: 0,
            budget: (bytes / 8 * 3).min(12 << 20),
            bytes: 0,
            entries: LruCache::unbounded(),
        }))
    }
    // Capture *before* opening the database snapshot. A concurrent
    // compactor could otherwise supply a packed header to a reader
    // whose snapshot still contains raw keys.
    pub(crate) fn snapshot(shared: &Shared) -> View {
        let cache = shared.lock();
        View {
            shared: shared.clone(),
            headers: cache.headers.clone(),
            generation: cache.generation,
        }
    }
    fn retire(&mut self, starts: &[u64]) {
        // Late misses from older snapshots must not refill retired slots.
        self.generation = self.generation.wrapping_add(1);
        if self.headers.is_empty() {
            return;
        }
        let headers = Arc::make_mut(&mut self.headers);
        for &start in starts {
            // A reader can populate the merged span before we take this lock.
            if start == starts[0]
                && headers
                    .get(&start)
                    .is_some_and(|(end, _)| *end >= starts[starts.len() - 1])
            {
                continue;
            }
            if let Some((_, bytes)) = headers.remove(&start) {
                self.remaining += bytes.len() + 96;
            }
        }
    }
    fn admit(&mut self, generation: u64, (start, end): Span, bytes: &[u8]) -> Option<Arc<[u8]>> {
        if generation != self.generation {
            return None;
        }
        // A metadata edit can advance the tail without starting another run.
        // Replace its directory instead of charging it once per revision.
        let mut available = self.remaining;
        if let Some((old_end, old)) = self.headers.get(&start) {
            if *old_end >= end {
                return (*old_end == end).then(|| old.clone());
            }
            available += old.len() + 96;
        }
        let charge = bytes.len() + 96;
        if charge > available {
            return None;
        }
        self.remaining = available - charge;
        let bytes: Arc<[u8]> = bytes.into();
        Arc::make_mut(&mut self.headers).insert(start, (end, bytes.clone()));
        Some(bytes)
    }
    fn remember(&mut self, key: Address, rows: &Arc<Entries>) {
        let size = key.1.capacity()
            + key.2.capacity()
            + 192
            + rows.batches.capacity() * std::mem::size_of::<(Batch, u32)>()
            + rows.bytes.capacity();
        if size > self.budget.min(64 << 10) || self.entries.contains(&key) {
            return;
        }
        self.bytes += size;
        self.entries.put(key, (rows.clone(), size));
        while self.bytes > self.budget {
            self.bytes -= self.entries.pop_lru().unwrap().1.1;
        }
    }
}
pub(crate) type Shared = Arc<Mutex<Cache>>;
type Recent = (Vec<u8>, String, Arc<Entries>);
pub(super) struct Packed {
    // Never hold a page guard across the query. Large scans would pin
    // every directory even when the cache is too small.
    count: u64,
    header: Option<Arc<[u8]>>,
    recent: RefCell<Option<Recent>>,
    shared: Option<(Span, Shared)>,
}

pub(crate) enum Value<'a> {
    Raw(Guard<'a>),
    Packed(Arc<Entries>, usize),
}
impl Value<'_> {
    pub fn value(&self) -> &[u8] {
        match self {
            Self::Raw(g) => g.value(),
            Self::Packed(rows, i) => rows.get(*i),
        }
    }
}

// Keep the list decoder shared by queries and offline run merging.
fn read_list(directory: &Directory<'_>, chunk: &mut &[u8], out: &mut Vec<u8>) -> Result<Batch> {
    let (tag, tail) = postcard::take_from_bytes::<u32>(chunk)?;
    let (batch, doc, age) = directory.row(tag >> 1)?;
    if tag & 1 == 1 {
        let (pos, after) = postcard::take_from_bytes::<u32>(tail)?;
        *chunk = after;
        postcard::to_io(&(1u8, doc, age, 1u8, pos), out)?;
    } else {
        let (data, after) = postcard::take_from_bytes::<&[u8]>(tail)?;
        *chunk = after;
        out.extend_from_slice(data);
    }
    Ok(batch)
}

impl Packed {
    pub(super) fn open(
        table: &Table,
        first: u64,
        cache: Option<(&View, u64)>,
    ) -> Result<Option<Self>> {
        let start = (first, cache.map_or(0, |(_, end)| end));
        let cache = cache.map(|(view, _)| view);
        let (count, header) = if let Some((_, bytes)) = cache
            .and_then(|c| c.headers.get(&first))
            .filter(|(end, _)| *end == start.1)
        {
            (directory::count(bytes)?, Some(bytes.clone()))
        } else {
            let Some(raw) = table.get(HEADER)? else {
                return Ok(None);
            };
            let header = raw.value();
            (
                Directory::parse(header)?.count,
                cache.and_then(|c| c.shared.lock().admit(c.generation, start, header)),
            )
        };
        Ok(Some(Self {
            count,
            header,
            recent: RefCell::default(),
            shared: cache.map(|c| (start, c.shared.clone())),
        }))
    }
    fn with_header<T>(&self, table: &Table, read: impl FnOnce(&[u8]) -> Result<T>) -> Result<T> {
        if let Some(header) = &self.header {
            return read(header);
        }
        let guard = table.get(HEADER)?.context("missing posting directory")?;
        read(guard.value())
    }
    pub(super) fn count(&self) -> u64 {
        self.count
    }
    fn may_contain(&self, table: &Table, word: &str) -> Result<bool> {
        self.with_header(table, |header| Ok(may_contain(header, self.count, word)))
    }
    fn decode(&self, table: &Table, fence: &[u8], data: &[u8], word: &str) -> Result<Arc<Entries>> {
        if let Some((key, term, rows)) = self.recent.borrow().as_ref()
            && key == fence
            && term == word
        {
            return Ok(rows.clone());
        }
        let key = self
            .shared
            .as_ref()
            .map(|(start, _)| (*start, fence.to_owned(), word.to_owned()));
        if let (Some((_, shared)), Some(k)) = (&self.shared, &key)
            && let Some((rows, _)) = shared.lock().entries.get(k)
        {
            *self.recent.borrow_mut() = Some((fence.to_vec(), word.to_owned(), rows.clone()));
            return Ok(rows.clone());
        }
        let rows = Arc::new(self.extract(table, data, word)?);
        if let (Some((_, shared)), Some(key)) = (&self.shared, key) {
            shared.lock().remember(key, &rows);
        }
        *self.recent.borrow_mut() = Some((fence.to_vec(), word.to_owned(), rows.clone()));
        Ok(rows)
    }

    fn extract(&self, table: &Table, data: &[u8], word: &str) -> Result<Entries> {
        let bytes = zstd::bulk::decompress(data, block_len(data)?)?;
        let mut rest = bytes.as_slice();
        let mut rows = Entries::default();
        while !rest.is_empty() {
            let ((term, mut chunk), tail) = postcard::take_from_bytes::<(&[u8], &[u8])>(rest)?;
            rest = tail;
            if term < word.as_bytes() {
                continue;
            }
            if term != word.as_bytes() {
                break;
            }
            self.with_header(table, |header| {
                let directory = Directory::parse(header)?;
                while !chunk.is_empty() {
                    let offset = rows.bytes.len() as u32;
                    let (at, first) = read_list(&directory, &mut chunk, &mut rows.bytes)?;
                    // Every tag and value occupies at least two bytes. A
                    // single large list can overshoot the target by one row.
                    ensure!(
                        rows.batches.len() < (self.count as usize).min(TARGET_LIMIT / 2 + 1)
                            && rows
                                .batches
                                .last()
                                .is_none_or(|r: &(Batch, u32)| r.0 < (at, first)),
                        "invalid posting block order"
                    );
                    rows.batches.push(((at, first), offset));
                }
                Ok(())
            })?;
            break;
        }
        rows.batches.shrink_to_fit();
        rows.bytes.shrink_to_fit();
        Ok(rows)
    }
    pub(super) fn get(
        &self,
        table: &Table,
        key: &[u8],
        word: &str,
        batch: Batch,
    ) -> Result<Option<Value<'static>>> {
        // Nearby probes for the same term often land in the same block.
        if let Some((_, term, rows)) = self.recent.borrow().as_ref()
            && word == term
            && let Some((first, _)) = rows.batches.first()
            && let Some((last, _)) = rows.batches.last()
            && *first <= batch
            && batch <= *last
        {
            return Ok(rows.find(batch));
        }
        if !self.may_contain(table, word)? {
            return Ok(None);
        }
        let (f, v) = table
            .range(..=key)?
            .next_back()
            .context("missing posting header")??;
        if f.value().is_empty() {
            return Ok(None);
        }
        let rows = self.decode(table, f.value(), v.value(), word)?;
        Ok(rows.find(batch))
    }

    pub(super) fn batches<'a>(
        &'a self,
        table: &'a Table,
        word: &str,
        upper: &[u8],
    ) -> Result<Batches<'a>> {
        if !self.may_contain(table, word)? {
            return Ok(Box::new(std::iter::empty()));
        }
        let mut blocks = table.range(..upper)?.rev();
        let word = word.to_owned();
        let mut rows = Arc::new(Entries::default());
        let mut remaining = 0;
        let mut done = false;
        Ok(Box::new(std::iter::from_fn(move || {
            loop {
                if remaining > 0 {
                    remaining -= 1;
                    let (at, first) = rows.batches[remaining].0;
                    return Some(Ok((
                        at,
                        first,
                        Some(Value::Packed(rows.clone(), remaining)),
                    )));
                }
                if done {
                    return None;
                }
                let (f, v) = match blocks.next()? {
                    Ok(x) => x,
                    Err(e) => return Some(Err(e.into())),
                };
                if f.value().is_empty() {
                    return None;
                }
                // The preceding block can overlap the requested term until
                // this lower fence falls strictly before its first possible key.
                done = f.value() < word.as_bytes();
                rows = match self.decode(table, f.value(), v.value(), &word) {
                    Ok(x) => x,
                    Err(e) => return Some(Err(e)),
                };
                remaining = rows.batches.len();
            }
        })))
    }
}

fn block_len(data: &[u8]) -> Result<usize> {
    let len = zstd::zstd_safe::get_frame_content_size(data)
        .ok()
        .flatten()
        .context("invalid posting block")?;
    ensure!(len <= MAX_BLOCK as u64, "oversized posting block");
    Ok(len as usize)
}

#[test]
fn stale_snapshots_cannot_reclaim_directory_space_after_retirement() {
    let shared = Cache::new(2048);
    let mut cache = shared.lock();
    let budget = cache.remaining;
    let data = [1; 256];
    for end in 10..100 {
        assert!(cache.admit(0, (1, end), &data).is_some());
    }
    assert_eq!(cache.headers.len(), 1);
    cache.retire(&[1, 100]);
    assert!(cache.admit(0, (100, 101), &data).is_none());
    assert_eq!(cache.remaining, budget);
    assert!(cache.admit(1, (1, 101), &data).is_some());
}
