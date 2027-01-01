//! Optional deferred indexing of immutable body text. One durable descriptor
//! points at a committed content batch. The log already contains the source
//! bytes, so the queue never stores another transcript or a mutable field.

use crate::{
    engine::Engine,
    model::{Location, Manifest, Record},
    read, search,
    search::postings,
    session::{metadata, order, preview},
    storage::{
        ACTIVITY, CHANGES, CREATED, EVENTS, FORKS, IDS, PENDING, SESSIONS, SKETCHES, TITLES,
        VECTORS, WAITING, log, save_manifest, unpack,
    },
};
use anyhow::{Context, Result, ensure};
use parking_lot::{Mutex, RwLock};
use redb::{
    ReadTransaction, ReadableDatabase, ReadableTable, ReadableTableMetadata,
    TableDefinition as Def, TableHandle, WriteTransaction,
};
use serde::Serialize;
use std::collections::HashSet;

pub(crate) const QUEUE: Def<u64, (u64, u32)> = Def::new("pending_body_terms");
const MAX_BATCHES: u64 = 4096;
const BATCH_BYTES: usize = 128 << 10;
const WINDOW_BYTES: usize = 512 << 10;
const WINDOW_BATCHES: usize = 64;

#[derive(Default)]
pub(crate) struct Indexing {
    pub gate: RwLock<()>,
    worker: Mutex<()>,
    // Ordered cursors for sealing and merging. One worker publishes at a time.
    pub(super) packing: Mutex<(u64, u64)>,
}

/// How far deferred body indexing has come, in workspace cursors.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct TextIndexStatus {
    /// Latest committed cursor.
    pub committed_through: u64,
    /// Every body through this cursor is searchable. Newer batches may
    /// already be searchable if they were written inline.
    pub indexed_through: u64,
    /// Committed batches whose body text is still queued.
    pub pending_batches: u64,
}

pub(crate) fn check_catalog(tx: &WriteTransaction, m: &Manifest) -> Result<()> {
    // A writer opening an absent table would silently create an empty
    // index.
    let tables: HashSet<_> = tx.list_tables()?.map(|t| t.name().to_owned()).collect();
    for name in [
        SESSIONS.name(),
        IDS.name(),
        EVENTS.name(),
        ACTIVITY.name(),
        WAITING.name(),
        FORKS.name(),
        CHANGES.name(),
        VECTORS.name(),
        PENDING.name(),
        SKETCHES.name(),
        postings::RUNS.name(),
        QUEUE.name(),
        preview::RECENT.name(),
        TITLES.name(),
        CREATED.name(),
        metadata::META.name(),
        metadata::FIELDS.name(),
        metadata::FEED.name(),
        metadata::EXTRA.name(),
        metadata::BATCHES.name(),
        metadata::OPERATIONS.name(),
        metadata::META_TERMS.name(),
        order::ROOTS.name(),
        order::NODES.name(),
    ] {
        ensure!(tables.contains(name), "missing catalog table {name}");
    }
    postings::check(tx, m, &tables)?;
    let pending = tx.open_table(QUEUE)?.len()?;
    ensure!(
        pending <= MAX_BATCHES && (pending > 0) == m.pending_text,
        "text indexing queue and manifest disagree"
    );
    Ok(())
}

pub(crate) fn eligible(tx: &WriteTransaction, bytes: usize) -> Result<bool> {
    // Each token needs at least one byte plus a separator or JSON framing.
    // Stay below the 65,536 distinct-term admission limit without having
    // to tokenize twice. Larger batches and overload use the inline path.
    Ok(bytes <= BATCH_BYTES && tx.open_table(QUEUE)?.len()? < MAX_BATCHES)
}

pub(crate) fn status(tx: &ReadTransaction, m: &Manifest) -> Result<TextIndexStatus> {
    let (indexed_through, pending_batches) = if m.pending_text {
        let queue = tx.open_table(QUEUE)?;
        let first = queue
            .first()?
            .context("empty text indexing queue")?
            .0
            .value();
        ensure!(first > 0 && first <= m.seq, "invalid text indexing cursor");
        (first - 1, queue.len()?)
    } else {
        (m.seq, 0)
    };
    Ok(TextIndexStatus {
        committed_through: m.seq,
        indexed_through,
        pending_batches,
    })
}

struct Work {
    first: u64,
    last: u64,
    bytes: u32,
    max_time: i64,
}

fn window(tx: &ReadTransaction, limit: usize, verify: bool) -> Result<Vec<Work>> {
    let m = read::manifest(tx)?;
    if !m.pending_text {
        return Ok(Vec::new());
    }
    let queue = tx.open_table(QUEUE)?;
    ensure!(
        (1..=MAX_BATCHES).contains(&queue.len()?),
        "invalid text indexing queue"
    );
    let batches = tx.open_table(metadata::BATCHES)?;
    let mut jobs = Vec::new();
    let mut total = 0;
    for item in queue.iter()?.take(limit) {
        let (key, val) = item?;
        let first = key.value();
        let (last, bytes) = val.value();
        ensure!(
            first > 0
                && first <= last
                && last - first < 100
                && last <= m.seq
                && (1..=BATCH_BYTES).contains(&(bytes as usize)),
            "invalid text indexing batch"
        );
        if !verify && total + bytes as usize > WINDOW_BYTES {
            break;
        }
        let (max_time, start) = batches.get(last)?.context("missing content batch")?.value();
        ensure!(first == start, "text indexing batch mismatch");
        total += bytes as usize;
        jobs.push(Work {
            first,
            last,
            bytes,
            max_time,
        });
    }
    Ok(jobs)
}

impl Work {
    fn locations(&self, tx: &ReadTransaction) -> Result<Vec<(Location, i64)>> {
        let events = tx.open_table(EVENTS)?;
        let mut rows = Vec::with_capacity((self.last - self.first + 1) as usize);
        let mut bytes = 0u64;
        for entry in events.range(self.first..=self.last)? {
            let (seq, data) = entry?;
            ensure!(
                seq.value() == self.first + rows.len() as u64,
                "gap in text indexing batch"
            );
            let row: Record = unpack(data.value())?;
            bytes += u64::from(row.loc.len);
            rows.push((row.loc, row.at));
        }
        ensure!(
            rows.len() as u64 == self.last - self.first + 1
                && bytes == u64::from(self.bytes)
                && rows.iter().map(|r| r.1).max() == Some(self.max_time),
            "invalid text indexing records"
        );
        Ok(rows)
    }
}

pub(crate) fn verify(tx: &ReadTransaction) -> Result<()> {
    for job in window(tx, MAX_BATCHES as usize, true)? {
        job.locations(tx)?;
    }
    Ok(())
}

impl Engine {
    /// Progress of deferred body indexing in the current snapshot.
    pub fn text_index_status(&self) -> Result<TextIndexStatus> {
        let tx = self.db.begin_read()?;
        status(&tx, &read::manifest(&tx)?)
    }

    pub(crate) fn pending_text_segment(&self) -> Result<u64> {
        let tx = self.db.begin_read()?;
        let first = tx
            .open_table(QUEUE)?
            .first()?
            .context("empty text indexing queue")?
            .0
            .value();
        Ok(read::record(&tx, first)?.loc.segment)
    }

    /// Index up to 64 queued batches, with a 512 KiB source window.
    /// Returns the number published. Safe to retry after interruption.
    pub fn index_pending(&self) -> Result<usize> {
        let _worker = self.indexing.worker.lock();
        let tx = self.db.begin_read()?;
        let jobs = window(&tx, WINDOW_BATCHES, false)?;
        if jobs.is_empty() {
            return Ok(0);
        }
        let count = jobs.len();
        let mut ready = Vec::with_capacity(count);
        let mut reader = log::Reader::default();
        for job in jobs {
            let mut index = search::Index::default();
            for (doc, (loc, at)) in job.locations(&tx)?.into_iter().enumerate() {
                let body = reader.body(&self.log, loc)?;
                index.body(
                    doc as u8,
                    job.max_time
                        .checked_sub(at)
                        .context("invalid text timestamp")? as u64,
                    &body[0],
                )?;
            }
            let prepared = index.prepare()?;
            ready.push((job, prepared));
        }
        drop(tx);
        // Events and body batch boundaries are immutable. Only this worker
        // removes descriptors. Concurrent appends can extend the queue.
        let mut writer = self.writer.lock();
        writer.ready()?;
        writer.failed = true;
        let tx = self.db.begin_write()?;
        let mut queue = tx.open_table(QUEUE)?;
        for (job, index) in ready {
            let current = queue
                .remove(job.first)?
                .context("missing text indexing batch")?;
            ensure!(
                current.value() == (job.last, job.bytes),
                "text indexing batch changed"
            );
            let run = postings::pending(&tx, job.first)?;
            index.flush(run, job.max_time, job.first)?;
        }
        let mut m = writer.m.clone();
        if queue.is_empty()? {
            m.pending_text = false;
            save_manifest(&tx, &m)?;
        }
        drop(queue);
        tx.commit()?;
        writer.m = m;
        writer.failed = false;
        Ok(count)
    }

    /// Catch up and return a committed cursor. While draining, new writers
    /// index inline so a continuous stream cannot extend the barrier.
    pub fn flush_text_index(&self) -> Result<u64> {
        let _gate = self.indexing.gate.write();
        while self.index_pending()? != 0 {}
        self.revision()
    }

    pub(crate) fn search_snapshot(&self, require_text: bool) -> Result<ReadTransaction> {
        let tx = self.db.begin_read()?;
        if !require_text || !read::manifest(&tx)?.pending_text {
            return Ok(tx);
        }
        drop(tx);
        let _gate = self.indexing.gate.write();
        while self.index_pending()? != 0 {}
        Ok(self.db.begin_read()?)
    }

    pub(crate) fn snapshot_status(tx: &ReadTransaction) -> Result<TextIndexStatus> {
        status(tx, &read::manifest(tx)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_indexes_are_not_recreated_on_open_or_restore() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let path = tmp.path().join("store");
        let db = Engine::open(&path)?;
        let tx = db.db.begin_write()?;
        tx.delete_table(metadata::META_TERMS)?;
        tx.commit()?;
        let pack = tmp.path().join("pack");
        db.backup(&pack)?;
        let restored = tmp.path().join("restored");
        let error = Engine::restore(pack, &restored).unwrap_err();
        assert!(error.to_string().contains("metadata_terms"));
        assert!(!restored.exists());
        for _ in 0..2 {
            let error = Engine::open(&path)
                .err()
                .context("opened damaged catalog")?;
            assert!(error.to_string().contains("metadata_terms"));
        }
        Ok(())
    }

    #[test]
    fn open_rejects_an_inconsistent_queue_marker() -> Result<()> {
        for queued in [false, true] {
            let tmp = tempfile::tempdir()?;
            let db = Engine::open(tmp.path())?;
            let tx = db.db.begin_write()?;
            if queued {
                tx.open_table(QUEUE)?.insert(1, (1, 12))?;
            } else {
                let mut m = db.writer.lock().m.clone();
                m.pending_text = true;
                save_manifest(&tx, &m)?;
            }
            tx.commit()?;
            drop(db);
            let err = Engine::open_existing(tmp.path())
                .err()
                .context("accepted conflicting state")?;
            assert!(err.to_string().contains("queue and manifest disagree"));
        }
        Ok(())
    }

    #[test]
    fn full_queue_uses_inline_indexing() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let db = Engine::open(tmp.path())?;
        let tx = db.db.begin_write()?;
        let mut queue = tx.open_table(QUEUE)?;
        for first in 1..=MAX_BATCHES {
            queue.insert(first, (first, 12))?;
        }
        drop(queue);
        assert!(!eligible(&tx, 12)?);
        tx.open_table(QUEUE)?.remove(1)?;
        assert!(eligible(&tx, BATCH_BYTES)?);
        assert!(!eligible(&tx, BATCH_BYTES + 1)?);
        tx.abort()?;
        Ok(())
    }
}
