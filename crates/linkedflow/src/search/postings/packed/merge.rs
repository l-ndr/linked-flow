//! Verify and merge immutable runs without tokenizing bodies or materializing
//! every posting. Each input holds one decoded block and one heap key.
use super::super::key;
use super::{
    Batch, Builder, Directory, Engine, HEADER, Lexicon, RUNS, Table, directory, may_contain, name,
    read, read_list,
};
use anyhow::{Context, Result, ensure};
use redb::{ReadTransaction, ReadableDatabase, ReadableTable, ReadableTableMetadata};
use std::{cmp::Reverse, collections::BinaryHeap};

// Bound input fan-in, directory scratch and the size of a publication.
// Leave unusually large lists in their original independently readable run.
const FAN_IN: usize = 16;
const LISTS: usize = 192 << 10;
const BYTES: u64 = 4 << 20;
const BLOCK: usize = 256 << 10;

struct Input<'a> {
    directory: Directory<'a>,
    header: &'a [u8],
    blocks: redb::Range<'a, &'static [u8], &'static [u8]>,
    raw: Vec<u8>,
    term: String,
    at: usize,
    end: usize,
    value: Vec<u8>,
    start: u64,
    last: u64,
    left: u64,
}

impl<'a> Input<'a> {
    fn new(table: &'a Table, header: &'a [u8], start: u64, last: u64) -> Result<Self> {
        let directory = Directory::parse(header)?;
        let mut blocks = table.iter()?;
        blocks.next().context("missing posting header")??;
        Ok(Self {
            left: directory.count,
            directory,
            header,
            blocks,
            raw: Vec::new(),
            term: String::new(),
            at: 0,
            end: 0,
            value: Vec::new(),
            start,
            last,
        })
    }

    // Return None only at a verified end of run. A partial input must
    // never replace the originals.
    fn advance(&mut self, base: u64, out: &mut Vec<u8>) -> Result<Option<Batch>> {
        let fence = if self.at == self.raw.len() {
            let Some(next) = self.blocks.next() else {
                ensure!(self.left == 0, "missing posting lists");
                return Ok(None);
            };
            let (fence, block) = next?;
            let len = super::block_len(block.value())?;
            self.raw.resize(len, 0);
            let actual = zstd::bulk::decompress_to_buffer(block.value(), &mut self.raw)?;
            ensure!(actual == len && len != 0, "invalid posting block");
            self.at = 0;
            self.end = 0;
            Some(fence)
        } else {
            None
        };
        if self.at == self.end {
            let ((term, chunk), rest) =
                postcard::take_from_bytes::<(&str, &[u8])>(&self.raw[self.at..])?;
            ensure!(
                !term.is_empty()
                    && !term.contains('\0')
                    && !chunk.is_empty()
                    && (self.at == 0 || term > self.term.as_str()),
                "invalid posting term"
            );
            ensure!(
                may_contain(self.header, self.directory.count, term),
                "invalid posting filter"
            );
            self.term.clear();
            self.term.push_str(term);
            self.end = self.raw.len() - rest.len();
            self.at = self.end - chunk.len();
        }
        let mut chunk = &self.raw[self.at..self.end];
        self.value.clear();
        let (time, seq) = read_list(&self.directory, &mut chunk, &mut self.value)?;
        ensure!(
            (self.start..=self.last).contains(&seq) && self.left > 0,
            "invalid posting sequence or count"
        );
        self.at = self.end - chunk.len();
        self.left -= 1;
        // Fences use the input's sequence base, even when the output
        // begins at an earlier run.
        if let Some(fence) = fence {
            key(out, &self.term, time, seq - self.start);
            ensure!(fence.value() == out.as_slice(), "invalid posting fence");
        }
        key(out, &self.term, time, seq - base);
        Ok(Some((time, seq)))
    }
}

// Check the actual query payload, including any inner compressed list.
// Body positions must remain below the region reserved for metadata.
fn verify_list((at, first): Batch, last: u64, value: &[u8]) -> Result<()> {
    ensure!(value.len() <= super::MAX_BLOCK, "oversized posting list");
    let docs = crate::search::decode_list(value)?;
    ensure!(!docs.is_empty(), "empty posting list");
    let mut prev = None;
    for doc in docs {
        ensure!(
            doc.doc < 100
                && prev.is_none_or(|p| p < doc.doc)
                && first
                    .checked_add(u64::from(doc.doc))
                    .is_some_and(|seq| seq <= last)
                && at.checked_sub(i64::try_from(doc.age)?).is_some(),
            "invalid posting document"
        );
        prev = Some(doc.doc);
        let mut pos = 0u32;
        ensure!(!doc.pos.is_empty(), "missing posting positions");
        for (i, delta) in doc.pos.into_iter().enumerate() {
            pos = pos
                .checked_add(delta)
                .context("posting position overflow")?;
            ensure!(
                (i == 0 || delta > 0) && pos < 1 << 30,
                "invalid posting position"
            );
        }
    }
    Ok(())
}

// Walk one tree at a time, without populating the query caches. A missing
// header turns a sealed tree into an apparent raw tree, so check both.
pub(crate) fn verify(tx: &ReadTransaction) -> Result<()> {
    let mut last = read::manifest(tx)?.seq;
    let (mut previous, mut current) = (Vec::new(), Vec::new());
    for run in tx.open_table(RUNS)?.iter()?.rev() {
        let start = run?.0.value();
        ensure!((1..=last).contains(&start), "invalid posting run");
        let table = tx.open_table(Lexicon::new(&name(start)))?;
        if let Some(header) = table.get(HEADER)? {
            let mut input = Input::new(&table, header.value(), start, last)?;
            previous.clear();
            while let Some(batch) = input.advance(start, &mut current)? {
                ensure!(previous < current, "unordered posting keys");
                verify_list(batch, last, &input.value)?;
                std::mem::swap(&mut previous, &mut current);
            }
        } else {
            for entry in table.iter()? {
                let (k, v) = entry?;
                let (_, batch) = super::split_key(k.value(), start)?;
                verify_list(batch, last, v.value())?;
            }
        }
        last = start - 1;
    }
    Ok(())
}

fn combine(tx: &ReadTransaction, starts: &[u64], count: usize) -> Result<Option<Builder>> {
    let tables = starts
        .iter()
        .map(|&s| tx.open_table(Lexicon::new(&name(s))))
        .collect::<Result<Vec<Table>, _>>()?;
    let headers = tables
        .iter()
        .map(|t| t.get(HEADER)?.context("unsealed posting run"))
        .collect::<Result<Vec<_>>>()?;
    let mut inputs = Vec::with_capacity(tables.len());
    let mut heap = BinaryHeap::new();
    let base = starts[0];
    // The selected group can stop before another sealed or raw tree.
    let last = match tx
        .open_table(RUNS)?
        .range(*starts.last().unwrap()..)?
        .nth(1)
    {
        Some(entry) => entry?.0.value() - 1,
        None => read::manifest(tx)?.seq,
    };
    for (i, table) in tables.iter().enumerate() {
        let end = starts.get(i + 1).map_or(last, |s| s - 1);
        let mut input = Input::new(table, headers[i].value(), starts[i], end)?;
        let mut k = Vec::new();
        input.advance(base, &mut k)?.context("empty sealed run")?;
        heap.push(Reverse((k, i)));
        inputs.push(input);
    }
    let mut output = Builder::new(count);
    let mut encoder = zstd::bulk::Compressor::new(3)?;
    let mut previous = Vec::new();
    while let Some(Reverse((mut k, i))) = heap.pop() {
        ensure!(previous < k, "unordered posting keys");
        let input = &mut inputs[i];
        if !output.push(&k, &input.value, base, &mut encoder)? {
            return Ok(None);
        }
        std::mem::swap(&mut k, &mut previous);
        if input.advance(base, &mut k)?.is_some() {
            heap.push(Reverse((k, i)))
        }
    }
    output.finish(&mut encoder, true)
}

// Return a contiguous set of sealed runs. Never skip over a raw tree
// inside a merge: deferred batches can still be destined for that tree.
fn select(
    tx: &ReadTransaction,
    cursor: &mut u64,
    sealed_through: u64,
    offline: bool,
) -> Result<(Vec<u64>, usize)> {
    let runs = tx.open_table(RUNS)?;
    // Mirrors reopen between submissions. Limit their startup scan to the
    // recent tail. Offline maintenance also checks the older prefix.
    if !offline && *cursor == 0 && runs.len()? > (2 * FAN_IN) as u64 {
        *cursor = runs
            .iter()?
            .rev()
            .nth(2 * FAN_IN - 1)
            .context("missing run")??
            .0
            .value();
    }
    let mut starts = Vec::new();
    let (mut lists, mut bytes) = (0, 0);
    for item in runs.range(*cursor..)? {
        let start = item?.0.value();
        let t = tx.open_table(Lexicon::new(&name(start)))?;
        let Some(header) = t.get(HEADER)? else {
            if start >= sealed_through {
                break;
            }
            // Empty or oversized trees can stay raw forever. Do not
            // let one prevent merging later, independent sealed runs.
            if starts.len() >= 2 {
                return Ok((starts, lists));
            }
            starts.clear();
            lists = 0;
            bytes = 0;
            *cursor = start.saturating_add(1);
            continue;
        };
        let n = directory::count(header.value())? as usize;
        // stats() would walk every leaf on each probe of a partial group.
        // Estimate by page count and check actual bytes only for a full group.
        let len = (t.len()? - 1)
            .saturating_mul(4096)
            .saturating_add(header.value().len() as u64);
        let skip = (!offline && directory::merged(header.value())?) || n > LISTS || len > BYTES;
        if skip || lists + n > LISTS || len > BYTES - bytes {
            if starts.len() >= 2 {
                return Ok((starts, lists));
            }
            starts.clear();
            lists = 0;
            bytes = 0;
        }
        if skip {
            *cursor = start.saturating_add(1);
            continue;
        }
        if starts.is_empty() {
            *cursor = start;
        }
        starts.push(start);
        lists += n;
        bytes += len;
        if starts.len() == FAN_IN {
            return Ok((starts, lists));
        }
    }
    if !offline || starts.len() < 2 {
        starts.clear();
    }
    Ok((starts, lists))
}

impl Engine {
    pub(super) fn merge_next(&self, offline: bool) -> Result<bool> {
        let mut state = self.indexing.packing.lock();
        let tx = self.db.begin_read()?;
        if !read::manifest(&tx)?.supports_packing() {
            return Ok(false);
        }
        let sealed_through = state.0;
        let (starts, output) = 'pick: loop {
            let (mut starts, mut count) = select(&tx, &mut state.1, sealed_through, offline)?;
            let Some(&last) = starts.last() else {
                return Ok(false);
            };
            let mut remaining = BYTES as usize;
            let mut prefix_count = 0;
            'check: for (i, &start) in starts.iter().enumerate() {
                let table = tx.open_table(Lexicon::new(&name(start)))?;
                let mut rows = 0;
                for entry in table.iter()? {
                    let (key, value) = entry?;
                    let n = key.value().len() + value.value().len();
                    if n > remaining
                        || (!key.value().is_empty() && super::block_len(value.value())? > BLOCK)
                    {
                        // Keep a usable prefix even when a later input is
                        // too large. Revisit the boundary on the next call.
                        if i >= 2 {
                            starts.truncate(i);
                            count = prefix_count;
                            break 'check;
                        }
                        state.1 = starts[0].saturating_add(1);
                        continue 'pick;
                    }
                    remaining -= n;
                    if key.value().is_empty() {
                        rows = directory::count(value.value())? as usize;
                    }
                }
                prefix_count += rows;
            }
            if let Some(output) = combine(&tx, &starts, count)? {
                break (starts, output);
            }
            state.1 = last.saturating_add(1);
        };
        let first = starts[0];
        let last = *starts.last().unwrap();
        drop(tx);
        // Only the packing worker can change a sealed tree. Writers can
        // append and publish pending work in other trees while we encode.
        let mut writer = self.writer.lock();
        writer.ready()?;
        let tx = self.db.begin_write()?;
        output.publish(&tx, first)?;
        let mut runs = tx.open_table(RUNS)?;
        for &start in &starts[1..] {
            ensure!(
                runs.remove(start)?.is_some() && tx.delete_table(Lexicon::new(&name(start)))?,
                "missing sealed run"
            );
        }
        drop(runs);
        writer.commit(tx)?;
        drop(writer);
        // Retire obsolete cache headers. Outstanding snapshots retain their
        // own Arcs, and the entry LRU evicts obsolete spans by byte budget.
        self.terms.lock().retire(&starts);
        state.1 = last.saturating_add(1);
        Ok(true)
    }
}

#[test]
fn verification_reads_the_whole_sealed_run() -> Result<()> {
    use crate::{Batch, Start, Write};
    use serde_json::json;

    let root = tempfile::tempdir()?;
    let db = Engine::open(root.path())?;
    let s = db.write(Write::Start(Start {
        title: "test".into(),
        ..Default::default()
    }))?;
    let event = serde_json::from_value(json!({
        "id": uuid::Uuid::new_v4(), "kind": "message", "body": "alpha beta beta"
    }))?;
    db.write(Write::Append(
        serde_json::from_value(s["id"].clone())?,
        Batch {
            expected_head: None,
            entities: vec![event],
            embedding_model: None,
        },
    ))?;
    assert_eq!(db.verify()?, 1);
    let label = name(2);
    let def = Lexicon::new(&label);
    let table = db.db.begin_read()?.open_table(def)?;
    let run = Builder::prepare(&table, 2)?.unwrap();
    assert_eq!(run.blocks.len(), 1);
    let (fence, block) = &run.blocks[0];
    let replace = |header: &[u8], key: &[u8], data: &[u8]| -> Result<()> {
        let mut writer = db.writer.lock();
        let tx = db.db.begin_write()?;
        tx.delete_table(def)?;
        let mut table = tx.open_table(def)?;
        if !header.is_empty() {
            table.insert(HEADER, header)?;
        }
        if !key.is_empty() {
            table.insert(key, data)?;
        }
        drop(table);
        writer.commit(tx)
    };
    let header = &run.directory;
    replace(header, fence, block)?;
    assert_eq!(db.verify()?, 1);
    replace(header, &[], &[])?;
    assert!(
        db.verify()
            .unwrap_err()
            .to_string()
            .contains("missing posting lists")
    );
    replace(header, b"bad", block)?;
    assert!(
        db.verify()
            .unwrap_err()
            .to_string()
            .contains("invalid posting fence")
    );
    replace(header, fence, &block[..block.len() - 1])?;
    assert!(db.verify().is_err());
    // The two terms and their framing are valid. Only the second list
    // is damaged: its document promises two positions but has one.
    let mut raw = postcard::to_stdvec(&("alpha", &[1u8, 0][..]))?;
    postcard::to_io(&("beta", &[0u8, 5, 1, 0, 0, 2, 1][..]), &mut raw)?;
    replace(header, fence, &zstd::bulk::compress(&raw, 3)?)?;
    assert!(db.verify().is_err());
    let mut broken = header.clone();
    broken[8] = 0;
    replace(&broken, fence, block)?;
    assert!(
        db.verify()
            .unwrap_err()
            .to_string()
            .contains("invalid posting filter")
    );
    replace(&[], fence, block)?;
    assert!(db.verify().is_err());
    Ok(())
}
