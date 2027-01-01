//! Posting trees: the titles, the metadata and the bodies each map a term to
//! the batches it occurs in. Body postings are split into a run of trees, so
//! that a commit writes to a small one. Each covers a range of sequences: find
//! the tree by sequence, even for deferred work and backfills.
//! Keys sort by (term, max batch time, first sequence).

#[cfg(test)]
use crate::{engine::Engine, storage::save_manifest};
use crate::{model::Manifest, read};
use anyhow::{Context, Result, ensure};
use redb::{
    AccessGuard, ReadOnlyTable, ReadTransaction, ReadableTable, ReadableTableMetadata,
    TableDefinition as Def, WriteTransaction,
};
use std::collections::HashSet;

mod packed;
pub(crate) use packed::{Cache, Shared, View, verify};
use packed::{Packed, Value};

pub(crate) type Lexicon<'a> = Def<'a, &'static [u8], &'static [u8]>;
/// The first sequence of each body tree.
pub(crate) const RUNS: Def<u64, ()> = Def::new("posting_runs");
pub(crate) const PREFIX: &str = "postings.";
// The thresholds use the admitted group size, including supplied vectors.
// Keep targets monotonic in both group size and the number of runs.
fn target(bytes: usize, splits: u64) -> u64 {
    let medium = 15 + splits / 128;
    let shift = if bytes <= 64 << 10 {
        (12 + splits / 64).min(medium)
    } else if bytes <= 384 << 10 {
        medium
    } else {
        18
    };
    // Bound packing work even after many years of rotations.
    1 << shift.min(18)
}

// UTF-8 tokens contain no NULs. The bytes after NUL compare in numeric
// order. Common whole-second timestamps and run-relative offsets need
// 5 + 2 bytes. Escapes retain microseconds, pre-epoch dates and long runs.
fn key(out: &mut Vec<u8>, term: &str, at: i64, offset: u64) {
    out.clear();
    out.extend_from_slice(term.as_bytes());
    out.push(0);
    let sec = at.div_euclid(1_000_000).clamp(0, u32::MAX as i64) as u32;
    out.extend_from_slice(&sec.to_be_bytes());
    if sec == 0 || sec == u32::MAX {
        out.extend_from_slice(&((at as u64) ^ (1 << 63)).to_be_bytes());
    } else {
        let sub = at.rem_euclid(1_000_000) as u32;
        if sub == 0 {
            out.push(0)
        } else {
            out.extend_from_slice(&(sub + (1 << 16)).to_be_bytes()[1..]);
        }
    }
    let short = offset.min(u16::MAX as u64) as u16;
    out.extend_from_slice(&short.to_be_bytes());
    if short == u16::MAX {
        out.extend_from_slice(&offset.to_be_bytes());
    }
}

fn parse(mut suffix: &[u8], start: u64) -> Result<(i64, u64)> {
    fn take<const N: usize>(s: &mut &[u8]) -> Result<[u8; N]> {
        let (chunk, rest) = s.split_first_chunk::<N>().context("short posting key")?;
        *s = rest;
        Ok(*chunk)
    }
    let sec = u32::from_be_bytes(take(&mut suffix)?);
    let at = if sec == 0 || sec == u32::MAX {
        let at = (u64::from_be_bytes(take(&mut suffix)?) ^ (1 << 63)) as i64;
        ensure!(
            at.div_euclid(1_000_000).clamp(0, u32::MAX as i64) == i64::from(sec),
            "invalid posting timestamp"
        );
        at
    } else {
        let [top] = take(&mut suffix)?;
        let fraction = if top == 0 {
            0
        } else {
            let [a, b] = take(&mut suffix)?;
            u32::from_be_bytes([0, top - 1, a, b])
        };
        ensure!(
            fraction < 1_000_000 && (top == 0 || fraction != 0),
            "invalid posting timestamp"
        );
        i64::from(sec) * 1_000_000 + i64::from(fraction)
    };
    let short = u16::from_be_bytes(take(&mut suffix)?);
    let offset = if short == u16::MAX {
        let offset = u64::from_be_bytes(take(&mut suffix)?);
        ensure!(offset >= u64::from(short), "invalid posting offset");
        offset
    } else {
        u64::from(short)
    };
    ensure!(suffix.is_empty(), "invalid posting key");
    Ok((
        at,
        start
            .checked_add(offset)
            .context("posting sequence overflow")?,
    ))
}

pub(crate) fn name(start: u64) -> String {
    format!("{PREFIX}{start}")
}

pub(crate) fn check(tx: &WriteTransaction, m: &Manifest, tables: &HashSet<String>) -> Result<()> {
    let runs = tx.open_table(RUNS)?;
    for item in runs.iter()? {
        let start = item?.0.value();
        ensure!(
            start > 0 && start <= m.seq && tables.contains(&name(start)),
            "invalid posting run"
        );
    }
    ensure!(
        runs.len()? == tables.iter().filter(|n| n.starts_with(PREFIX)).count() as u64,
        "posting directory mismatch"
    );
    Ok(())
}

pub(crate) struct Writer<'tx> {
    table: redb::Table<'tx, &'static [u8], &'static [u8]>,
    start: u64,
    scratch: Vec<u8>,
}
impl<'tx> Writer<'tx> {
    /// Keys hold offsets from `start`. Titles and metadata start at zero.
    pub fn open(tx: &'tx WriteTransaction, def: Lexicon<'_>, start: u64) -> Result<Self> {
        Ok(Self {
            table: tx.open_table(def)?,
            start,
            scratch: Vec::new(),
        })
    }
    fn run(tx: &'tx WriteTransaction, start: u64) -> Result<Self> {
        Self::open(tx, Def::new(&name(start)), start)
    }
    pub fn insert(&mut self, term: &str, at: i64, first: u64, bytes: &[u8]) -> Result<()> {
        key(&mut self.scratch, term, at, first - self.start);
        self.table.insert(self.scratch.as_slice(), bytes)?;
        Ok(())
    }
    pub fn get(&mut self, term: &str, at: i64, first: u64) -> Result<Option<Guard<'_>>> {
        key(&mut self.scratch, term, at, first - self.start);
        Ok(self.table.get(self.scratch.as_slice())?)
    }
    pub fn remove(&mut self, term: &str, at: i64, first: u64) -> Result<()> {
        key(&mut self.scratch, term, at, first - self.start);
        self.table.remove(self.scratch.as_slice())?;
        Ok(())
    }
}

/// The body tree for a new batch: the newest, or another once that is full.
pub(crate) fn append(
    tx: &WriteTransaction,
    first: u64,
    bytes: usize,
    pending: bool,
) -> Result<Writer<'_>> {
    let mut runs = tx.open_table(RUNS)?;
    if let Some((start, _)) = runs.last()? {
        let writer = Writer::run(tx, start.value())?;
        let mut used = writer.table.len()?;
        // Reserve room for queued lists too. A word needs at least one
        // byte and a separator. Bound the scan to one indexing window.
        if pending {
            for (index, row) in tx
                .open_table(super::indexing::QUEUE)?
                .range(start.value()..)?
                .enumerate()
            {
                let (_, job) = row?;
                if index == 64 {
                    used = u64::MAX;
                    break;
                }
                used += u64::from(job.value().1).div_ceil(2);
            }
        }
        if used < target(bytes, runs.len()? - 1) && writer.table.get(packed::HEADER)?.is_none() {
            return Ok(writer);
        }
    }
    runs.insert(first, ())?;
    Writer::run(tx, first)
}
/// The body tree that was chosen when the batch was committed.
pub(crate) fn pending(tx: &WriteTransaction, first: u64) -> Result<Writer<'_>> {
    let start = tx
        .open_table(RUNS)?
        .range(..=first)?
        .next_back()
        .context("missing posting run")??
        .0
        .value();
    let run = Writer::run(tx, start)?;
    ensure!(
        run.table.get(packed::HEADER)?.is_none(),
        "pending batch targets sealed postings"
    );
    Ok(run)
}

type Guard<'a> = AccessGuard<'a, &'static [u8]>;
pub(crate) type Anchor<'a> = (i64, u64, Option<Value<'a>>);
pub(crate) type Batches<'a> = Box<dyn Iterator<Item = Result<Anchor<'a>>> + 'a>;
pub(crate) struct Tree {
    table: ReadOnlyTable<&'static [u8], &'static [u8]>,
    packed: Option<Packed>,
    start: u64,
}
impl Tree {
    pub fn open(
        tx: &ReadTransaction,
        def: Lexicon<'_>,
        start: u64,
        cache: Option<(&View, u64)>,
    ) -> Result<Self> {
        let table = tx.open_table(def)?;
        let packed = if start == 0 {
            None
        } else {
            Packed::open(&table, start, cache)?
        };
        Ok(Self {
            table,
            start,
            packed,
        })
    }
    pub fn get(
        &self,
        (word, at, first): (&str, i64, u64),
        scratch: &mut Vec<u8>,
    ) -> Result<Option<Value<'_>>> {
        key(scratch, word, at, first - self.start);
        if let Some(packed) = &self.packed {
            return packed.get(&self.table, scratch, word, (at, first));
        }
        Ok(self.table.get(scratch.as_slice())?.map(Value::Raw))
    }
    /// The batches with this word, newest first.
    pub fn batches(&self, word: &str) -> Result<Batches<'_>> {
        let mut prefix = word.as_bytes().to_vec();
        prefix.push(0);
        let mut upper = prefix.clone();
        upper[word.len()] = 1;
        if let Some(packed) = &self.packed {
            return packed.batches(&self.table, word, &upper);
        }
        let n = prefix.len();
        let range = self.table.range(prefix.as_slice()..upper.as_slice())?;
        Ok(Box::new(range.rev().map(move |e| {
            let (k, v) = e?;
            let (at, first) = parse(&k.value()[n..], self.start)?;
            Ok((at, first, Some(Value::Raw(v))))
        })))
    }
}
pub(crate) struct Runs(Vec<Tree>);
impl Runs {
    pub fn open(tx: &ReadTransaction) -> Result<Self> {
        Self::select(tx, None, None)
    }
    pub(super) fn select(
        tx: &ReadTransaction,
        mut ids: Option<&[u64]>,
        cache: Option<&View>,
    ) -> Result<Self> {
        let seq = read::manifest(tx)?.seq;
        let mut last = seq;
        let mut runs = Vec::new();
        // Each batch belongs to one tree. A sparse plan lists eligible
        // sequences in order, so skip unrelated tables and their headers.
        for item in tx.open_table(RUNS)?.iter()?.rev() {
            let start = item?.0.value();
            ensure!(start > 0 && start <= seq, "invalid posting run");
            let end = last;
            last = start - 1;
            if let Some(remaining) = ids {
                if remaining.is_empty() {
                    break;
                }
                let split = remaining.partition_point(|&id| id < start);
                if split == remaining.len() {
                    continue;
                }
                ids = Some(&remaining[..split]);
            }
            runs.push(Tree::open(
                tx,
                Def::new(&name(start)),
                start,
                cache.map(|v| (v, end)),
            )?);
        }
        runs.reverse();
        Ok(Self(runs))
    }
    pub fn newest_first(&self) -> impl Iterator<Item = &Tree> {
        self.0.iter().rev()
    }
    pub fn at(&self, first: u64) -> Result<&Tree> {
        let after = self.0.partition_point(|t| t.start <= first);
        self.0[..after].last().context("missing posting run")
    }
    pub fn count(&self) -> usize {
        self.0.len()
    }
    pub fn packed_count(&self) -> usize {
        self.0.iter().filter(|t| t.packed.is_some()).count()
    }
    pub fn len(&self) -> Result<u64> {
        self.0.iter().try_fold(0u64, |n, t| {
            let count = match &t.packed {
                Some(p) => p.count(),
                None => t.table.len()?,
            };
            n.checked_add(count).context("posting count overflow")
        })
    }
}

#[cfg(test)]
#[test]
fn a_missing_tree_or_an_unlisted_one_rejects_open() -> Result<()> {
    for listed in [true, false] {
        let root = tempfile::tempdir()?;
        let db = Engine::open(root.path())?;
        let tx = db.db.begin_write()?;
        let mut m = db.writer.lock().m.clone();
        m.seq = 1;
        if listed {
            tx.open_table(RUNS)?.insert(1, ())?;
        } else {
            Writer::run(&tx, 1)?;
        }
        save_manifest(&tx, &m)?;
        tx.commit()?;
        drop(db);
        let err = Engine::open_existing(root.path())
            .err()
            .context("opened inconsistent catalog")?;
        assert!(err.to_string().contains("posting"));
    }
    Ok(())
}

#[test]
fn old_snapshots_ignore_newly_cached_headers() -> Result<()> {
    use redb::ReadableDatabase;
    let root = tempfile::tempdir()?;
    let db = Engine::open(root.path())?;
    let tx = db.db.begin_write()?;
    let mut manifest = read::manifest(&db.db.begin_read()?)?;
    manifest.seq = 2;
    for seq in 1..=2 {
        tx.open_table(RUNS)?.insert(seq, ())?;
        Writer::run(&tx, seq)?.insert("hit", 0, seq, &[1, 0, 0, 1, 4])?;
    }
    save_manifest(&tx, &manifest)?;
    tx.commit()?;
    let view = Cache::snapshot(&db.terms);
    let old = db.db.begin_read()?;
    assert!(db.compact_postings()?);
    let new = db.db.begin_read()?;
    let check = |tx, cache: &View, packed| -> Result<()> {
        let runs = Runs::select(tx, Some(&[1]), Some(cache))?;
        assert_eq!(runs.count(), 1);
        assert_eq!(runs.packed_count(), packed);
        let tree = runs.at(1)?;
        let hit = tree.get(("hit", 0, 1), &mut Vec::new())?.unwrap();
        assert_eq!(hit.value(), &[1, 0, 0, 1, 4]);
        assert!(tree.batches("absent")?.next().is_none());
        Ok(())
    };
    check(&new, &Cache::snapshot(&db.terms), 1)?;
    check(&old, &view, 0)?;
    check(&new, &Cache::snapshot(&db.terms), 1)?;
    check(&new, &Cache::snapshot(&Cache::new(0)), 1)
}

#[test]
fn sparse_commits_use_smaller_runs_with_bounded_growth() {
    for splits in [0, 63, 64, 127, 128, 512, 1_024, u64::MAX] {
        let small = target(64 << 10, splits);
        let medium = target(65 << 10, splits);
        let large = target(385 << 10, splits);
        assert!(small <= medium && medium <= large);
        assert!(small >= 4096);
    }
    assert_eq!(target(1024, 64), 8192);
    assert_eq!(target(128 << 10, 128), 65536);
    assert_eq!(target(1 << 20, 32), 262144);
}

#[test]
fn compact_keys_preserve_order_at_every_escape() -> Result<()> {
    let boundary = i64::from(u32::MAX) * 1_000_000;
    let mut prev = Vec::new();
    let mut bytes = Vec::new();
    for word in ["a", "aa", "x", "ος"] {
        for at in [
            i64::MIN,
            -1,
            0,
            999_999,
            1_000_000,
            1_000_001,
            1_065_535,
            1_065_536,
            1_999_999,
            2_000_000,
            boundary - 1,
            boundary,
            boundary + 1,
            i64::MAX,
        ] {
            for delta in [0, 1, 65534, 65535, 65536, u64::MAX] {
                key(&mut bytes, word, at, delta);
                assert!(bytes > prev);
                let suffix = &bytes[word.len() + 1..];
                assert_eq!(parse(suffix, 0)?, (at, delta));
                for end in 0..suffix.len() {
                    assert!(parse(&suffix[..end], 0).is_err())
                }
                if delta == u64::MAX {
                    assert!(parse(suffix, 1).is_err())
                }
                std::mem::swap(&mut prev, &mut bytes);
            }
        }
    }
    Ok(())
}

#[test]
fn merged_snapshots_keep_distinct_headers_fences_and_sparse_results() -> Result<()> {
    use redb::ReadableDatabase;
    let root = tempfile::tempdir()?;
    let db = Engine::open(root.path())?;
    let tx = db.db.begin_write()?;
    let mut manifest = read::manifest(&db.db.begin_read()?)?;
    manifest.seq = 18;
    for seq in 1..=18 {
        tx.open_table(RUNS)?.insert(seq, ())?;
        let mut run = Writer::run(&tx, seq)?;
        // An empty raw run must not permanently strand later candidates.
        if seq != 1 {
            run.insert("common", -4, seq, &[1, 0, 0, 1, seq as u8])?;
            run.insert(&format!("extra{seq}"), -4, seq, &[1, 0, 0, 1, 42])?;
        }
    }
    save_manifest(&tx, &manifest)?;
    tx.commit()?;
    for _ in 0..16 {
        assert!(db.compact_postings()?);
    }
    let old = db.db.begin_read()?;
    let check = |tx, cache: &View, n| -> Result<()> {
        let runs = Runs::select(tx, Some(&[2, 17]), Some(cache))?;
        assert_eq!(runs.count(), n);
        for seq in [2, 17] {
            let tree = runs.at(seq)?;
            let key = format!("extra{seq}");
            assert!(tree.get((&key, -4, seq), &mut Vec::new())?.is_some());
            let v = tree.get(("common", -4, seq), &mut Vec::new())?.unwrap();
            assert_eq!(v.value(), &[1, 0, 0, 1, seq as u8]);
        }
        Ok(())
    };
    check(&old, &Cache::snapshot(&db.terms), 2)?;
    let held = Cache::snapshot(&db.terms);
    assert!(db.compact_postings()?);
    let new = db.db.begin_read()?;
    check(&new, &held, 1)?;
    check(&old, &held, 2)?;
    check(&new, &Cache::snapshot(&db.terms), 1)?;
    assert!(!db.compact_postings()?);
    Ok(())
}

#[test]
fn fixed_width_directory_remains_searchable_across_upgrade_and_merge() -> Result<()> {
    use redb::ReadableDatabase;
    let dir = tempfile::tempdir()?;
    let db = Engine::open(dir.path())?;
    let mut m = read::manifest(&db.db.begin_read()?)?;
    m.version = 9;
    m.seq = 3;
    let tx = db.db.begin_write()?;
    // The fixed-width directory stores a Bloom filter followed by 25-byte rows.
    let at = -42_i64;
    let mut header = 1_u64.to_le_bytes().to_vec();
    header.push(0xff);
    header.extend_from_slice(&at.to_le_bytes());
    header.extend_from_slice(&1_u64.to_le_bytes());
    header.extend_from_slice(&[0; 9]);
    let mut fence = Vec::new();
    key(&mut fence, "old", at, 0);
    let bytes = postcard::to_stdvec(&(&b"old"[..], &[1u8, 7][..]))?;
    let block = zstd::bulk::compress(&bytes, 3)?;
    {
        let mut table = tx.open_table(Lexicon::new(&name(1)))?;
        table.insert(packed::HEADER, header.as_slice())?;
        table.insert(fence.as_slice(), block.as_slice())?;
    }
    for first in 1..=3 {
        tx.open_table(RUNS)?.insert(first, ())?;
        if first != 1 {
            Writer::run(&tx, first)?.insert("old", at, first, &[1, 0, 0, 1, 9])?;
        }
    }
    save_manifest(&tx, &m)?;
    tx.commit()?;
    drop(db);

    let check = |db: &Engine| -> Result<()> {
        let tx = db.db.begin_read()?;
        let runs = Runs::select(&tx, None, None)?;
        for first in 1..=3 {
            let row = runs
                .at(first)?
                .get(("old", at, first), &mut Vec::new())?
                .unwrap();
            assert_eq!(row.value(), &[1, 0, 0, 1, if first == 1 { 7 } else { 9 }]);
        }
        Ok(())
    };
    let db = Engine::open_existing(dir.path())?;
    check(&db)?;
    assert!(!db.compact_postings()?);
    drop(db);
    Engine::upgrade_catalog(dir.path(), Some(m.store))?;
    let mut db = Engine::open_existing(dir.path())?;
    assert!(db.compact_postings()?);
    check(&db)?;
    assert_eq!(db.pack_runs()?, 1);
    check(&db)?;
    Ok(())
}

#[test]
fn oversized_block_leaves_both_adjacent_groups_mergeable() -> Result<()> {
    use redb::ReadableDatabase;
    let dir = tempfile::tempdir()?;
    let mut db = Engine::open(dir.path())?;
    let mut m = read::manifest(&db.db.begin_read()?)?;
    m.seq = 6;
    let tx = db.db.begin_write()?;
    let large = vec![2; 257 << 10];
    for seq in 1..=6 {
        tx.open_table(RUNS)?.insert(seq, ())?;
        let value = if seq == 3 {
            &large[..]
        } else {
            &[1, 0, 0, 1, 42]
        };
        Writer::run(&tx, seq)?.insert("term", 0, seq, value)?;
    }
    save_manifest(&tx, &m)?;
    tx.commit()?;
    assert_eq!(db.pack_runs()?, 7);
    let tx = db.db.begin_read()?;
    let runs = Runs::open(&tx)?;
    assert_eq!(runs.count(), 4);
    assert_eq!(runs.len()?, 6);
    for seq in 1..=6 {
        let row = runs
            .at(seq)?
            .get(("term", 0, seq), &mut Vec::new())?
            .unwrap();
        assert_eq!(
            row.value(),
            if seq == 3 {
                &large[..]
            } else {
                &[1, 0, 0, 1, 42]
            }
        );
    }
    Ok(())
}

#[test]
fn reopening_does_not_merge_an_already_drained_tail() -> Result<()> {
    use redb::ReadableDatabase;
    let dir = tempfile::tempdir()?;
    let db = Engine::open(dir.path())?;
    let tx = db.db.begin_write()?;
    let mut m = read::manifest(&db.db.begin_read()?)?;
    m.seq = 32;
    // One full group, fifteen sealed neighbors, and one active tree.
    // A restart must not count the first output as a sixteenth input.
    for seq in 1..=32 {
        tx.open_table(RUNS)?.insert(seq, ())?;
        Writer::run(&tx, seq)?.insert("term", 0, seq, &[1, 0, 0, 1, 42])?;
    }
    save_manifest(&tx, &m)?;
    tx.commit()?;
    while db.compact_postings()? {}
    assert_eq!(Runs::open(&db.db.begin_read()?)?.count(), 17);
    drop(db);
    let mut db = Engine::open_existing(dir.path())?;
    assert!(!db.compact_postings()?);
    assert_eq!(db.pack_runs()?, 1);
    let runs = Runs::open(&db.db.begin_read()?)?;
    assert_eq!(runs.count(), 2);
    assert_eq!(runs.len()?, 32);
    Ok(())
}
