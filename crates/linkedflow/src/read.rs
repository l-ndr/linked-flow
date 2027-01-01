//! Reads take one catalog snapshot each: sessions, feeds, history and context,
//! entities, changes and the integrity check. Bodies are loaded after the
//! snapshot is released, so a cold read never holds it open.

use crate::{
    engine::Engine,
    model::{Fault, Manifest, Record, Session, State, require},
    search::{indexing, postings, vector},
    session::{metadata, order, preview},
    storage::log::Reader,
    storage::{
        ACTIVITY, CATALOG, CHANGES, EVENTS, FORKS, IDS, PENDING, ROOT, SESSIONS, VECTORS, WAITING,
        unpack,
    },
};
use anyhow::{Context, Result, ensure};
use redb::{ReadTransaction, ReadableDatabase, ReadableTable, ReadableTableMetadata};
use serde_json::{Value, json};
use uuid::Uuid;

pub(crate) fn session(tx: &ReadTransaction, id: Uuid) -> Result<Session> {
    unpack(
        tx.open_table(SESSIONS)?
            .get(id.as_u128())?
            .ok_or(Fault::Missing("session"))?
            .value(),
    )
}
pub(crate) fn manifest(tx: &ReadTransaction) -> Result<Manifest> {
    unpack(tx.open_table(ROOT)?.get(0)?.context("manifest")?.value())
}
pub(crate) fn record(tx: &ReadTransaction, seq: u64) -> Result<Record> {
    unpack(
        tx.open_table(EVENTS)?
            .get(seq)?
            .context("missing entity")?
            .value(),
    )
}
fn detail(tx: &ReadTransaction, s: &Session, latest_count: usize) -> Result<Value> {
    let mut out = s.summary();
    if latest_count == 0 || s.latest.is_empty() {
        out["latest"] = json!([]);
        return Ok(out);
    }
    let entries = preview::read(tx, s.id)?;
    let events = tx.open_table(EVENTS)?;
    let mut latest = Vec::with_capacity(latest_count.min(s.latest.len()));
    for (i, seq) in s.latest.iter().take(latest_count).enumerate() {
        let guard = events.get(seq)?.context("missing preview")?;
        let row: Record<&str> = postcard::from_bytes(guard.value())?;
        let text = preview::lookup(&entries, *seq);
        latest.push(row.summary_at(s.id, s.depth - i as u64, text));
    }
    out["latest"] = Value::Array(latest);
    Ok(out)
}
fn add_body(out: &mut Value, mut fields: Value, meta: (u64, Value)) {
    out["preview"] = Value::String(preview::text(&fields[0]));
    out["body"] = fields[0].take();
    out["meta"] = meta.1;
    out["metadata_revision"] = json!(meta.0);
}

// Everything needed after releasing the catalog snapshot. The decoded
// size is known before any local file or archive read.
struct PageRow {
    event: Record,
    preview: Option<String>,
    meta: (u64, Value),
    charge: Option<(u64, bool)>,
}
impl PageRow {
    fn read(
        raw: &[u8],
        seq: u64,
        metadata: Option<&impl ReadableTable<u64, (u64, &'static [u8])>>,
    ) -> Result<(Self, usize)> {
        let event: Record = unpack(raw)?;
        let mut size = event.loc.len as usize;
        let meta = if let Some(table) = metadata
            && let Some(entry) = table.get(seq)?
        {
            let (revision, bytes) = entry.value();
            size += bytes.len();
            (revision, serde_json::from_slice(bytes)?)
        } else {
            (0, json!({}))
        };
        Ok((
            Self {
                event,
                preview: None,
                meta,
                charge: None,
            },
            size,
        ))
    }
}

fn check_limit(limit: usize) -> Result<()> {
    require((1..=100).contains(&limit), "limit outside 1..100")
}

// Intersect the two indexes on (activity time, session ID) in descending
// order. Step through interleaved keys, then seek past a gap if one side
// stays ahead. Only matching sessions need summary or preview reads.
fn scoped_waiting(
    tx: &ReadTransaction,
    org: &str,
    owner: &str,
    end: (i64, u128),
    limit: usize,
    latest: usize,
) -> Result<Vec<Value>> {
    use std::cmp::Ordering;
    let scope = tx.open_table(metadata::FEED)?;
    let waiting = tx.open_table(WAITING)?;
    let start = (org, owner, i64::MIN, 0);
    let mut scoped = scope.range(start..(org, owner, end.0, end.1))?;
    let mut global = waiting.range(..end)?;
    let mut left = scoped.next_back().transpose()?;
    let mut right = global.next_back().transpose()?;
    let mut previous = Ordering::Equal;
    let mut out = Vec::with_capacity(limit);
    while let (Some((a, _)), Some((b, _))) = (&left, &right) {
        let (_, _, at, sid) = a.value();
        let key = b.value();
        let cmp = (at, sid).cmp(&key);
        match cmp {
            Ordering::Equal => {
                out.push(detail(tx, &session(tx, Uuid::from_u128(sid))?, latest)?);
                if out.len() == limit {
                    break;
                }
            }
            Ordering::Greater if cmp == previous => {
                scoped = scope.range(start..=(org, owner, key.0, key.1))?;
            }
            Ordering::Less if cmp == previous => {
                global = waiting.range(..=(at, sid))?;
            }
            _ => {}
        }
        if cmp != Ordering::Less {
            left = scoped.next_back().transpose()?;
        }
        if cmp != Ordering::Greater {
            right = global.next_back().transpose()?;
        }
        previous = cmp;
    }
    Ok(out)
}

impl Engine {
    /// Latest committed workspace cursor. Individual session revisions can lag it.
    pub fn revision(&self) -> Result<u64> {
        let tx = self.db.begin_read()?;
        Ok(manifest(&tx)?.seq)
    }
    /// Store identity, format, counts, indexing progress and archive statistics.
    pub fn stats(&self) -> Result<Value> {
        let tx = self.db.begin_read()?;
        let m = manifest(&tx)?;
        let postings = postings::Runs::open(&tx)?;
        Ok(json!({
            "version": m.format(),
            "upgrade_available": m.version != CATALOG,
            "store": m.store,
            "revision": m.seq,
            "sessions": tx.open_table(SESSIONS)?.len()?,
            "entities": tx.open_table(EVENTS)?.len()?,
            "order_nodes": tx.open_table(order::NODES)?.len()?,
            "order_roots": tx.open_table(order::ROOTS)?.len()?,
            "filter_blocks": tx.open_table(metadata::FIELDS)?.len()?,
            "metadata_postings": tx.open_table(metadata::META_TERMS)?.len()?,
            "text_index": indexing::status(&tx, &m)?,
            "postings": postings.len()?,
            "posting_trees": postings.count(),
            "packed_trees": postings.packed_count(),
            "embedding_model": m.model,
            "pending_embeddings": tx.open_table(PENDING)?.len()?,
            "vectors": tx.open_table(VECTORS)?.len()?,
            "active_segment": m.segment,
            "active_bytes": m.tail,
            "archived_segments": m.archived,
            "cold": self.log.cold.stats(),
        }))
    }
    /// Current session state and up to ten recent event summaries.
    pub fn session(&self, id: Uuid) -> Result<Value> {
        self.session_preview(id, 10)
    }
    /// Set `latest` to zero for just the session or up to ten for recent summaries.
    pub fn session_preview(&self, id: Uuid, latest: usize) -> Result<Value> {
        require(latest <= 10, "latest outside 0..10")?;
        let tx = self.db.begin_read()?;
        detail(&tx, &session(&tx, id)?, latest)
    }
    /// List sessions by descending activity with up to ten recent event summaries.
    /// Pass the preceding page's last session ID as the exclusive `before` cursor.
    pub fn sessions(
        &self,
        limit: usize,
        waiting: bool,
        before: Option<Uuid>,
    ) -> Result<Vec<Value>> {
        self.scoped_sessions(limit, waiting, before, 10, None, None)
    }
    /// Select by current organization, owner and optional waiting status.
    /// Each call takes a new snapshot. Concurrent activity may reorder pages.
    pub fn scoped_sessions(
        &self,
        limit: usize,
        waiting: bool,
        before: Option<Uuid>,
        latest: usize,
        org: Option<&str>,
        owner: Option<&str>,
    ) -> Result<Vec<Value>> {
        check_limit(limit)?;
        require(latest <= 10, "latest outside 0..10")?;
        let tx = self.db.begin_read()?;
        let end = match before {
            Some(id) => (session(&tx, id)?.updated, id.as_u128()),
            None => (i64::MAX, u128::MAX),
        };
        if org.is_some() || owner.is_some() {
            for value in [org, owner].into_iter().flatten() {
                metadata::identity(value)?
            }
            let (a, b) = (org.unwrap_or(""), owner.unwrap_or(""));
            if waiting {
                return scoped_waiting(&tx, a, b, end, limit, latest);
            }
            let mut out = vec![];
            for entry in tx
                .open_table(metadata::FEED)?
                .range((a, b, i64::MIN, 0)..(a, b, end.0, end.1))?
                .rev()
            {
                let s = session(&tx, Uuid::from_u128(entry?.0.value().3))?;
                out.push(detail(&tx, &s, latest)?);
                if out.len() == limit {
                    break;
                }
            }
            return Ok(out);
        }
        let activity = tx.open_table(if waiting { WAITING } else { ACTIVITY })?;
        let mut out = Vec::new();
        for item in activity.range(..end)?.rev().take(limit) {
            let (_, id) = item?.0.value();
            out.push(detail(&tx, &session(&tx, Uuid::from_u128(id))?, latest)?);
        }
        Ok(out)
    }
    /// Fetch a body, current metadata, original position, direct branches and
    /// reconstructed embedding. Use [`Self::history_at`] for a specific occurrence.
    pub fn entity(&self, id: Uuid) -> Result<Value> {
        self.load_entity(id, true)
    }
    /// As [`Self::entity`], optionally skipping the vector read and reconstruction.
    pub fn load_entity(&self, id: Uuid, include_vector: bool) -> Result<Value> {
        let tx = self.db.begin_read()?;
        let seq = tx
            .open_table(IDS)?
            .get(id.as_u128())?
            .ok_or(Fault::Missing("entity"))?
            .value();
        let row = record(&tx, seq)?;
        let branches = tx
            .open_table(FORKS)?
            .range((id.as_u128(), 0)..=(id.as_u128(), u64::MAX))?
            .rev()
            .take(100)
            .map(|item| Ok(Uuid::from_u128(item?.1.value())))
            .collect::<Result<Vec<_>>>()?;
        let embedding = if include_vector && row.vector {
            let table = tx.open_table(VECTORS)?;
            let bytes = table.get((row.at, seq))?.context("missing vector")?;
            Some(vector::restore(bytes.value())?)
        } else {
            None
        };
        let meta = metadata::read(&tx, seq)?;
        drop(tx);
        let mut out = row.summary_at(row.session, row.depth, None);
        add_body(&mut out, Reader::default().body(&self.log, row.loc)?, meta);
        out["birth_depth"] = json!(row.depth);
        out["branches"] = json!(branches);
        if include_vector {
            out["embedding"] = json!(embedding);
        }
        Ok(out)
    }
    /// Load up to `limit` events in session order after the given depth.
    /// Start at zero and advance to the last returned depth.
    pub fn history(&self, id: Uuid, after: u64, limit: usize) -> Result<Vec<Value>> {
        self.history_at(id, None, after, limit, usize::MAX, false)
    }
    /// Newest contiguous session suffix, oldest first. The default budget is
    /// 400,000 tokens. Callers can supply any positive budget per request.
    ///
    /// A positive integer `meta.tokenCount` is authoritative. Otherwise the
    /// charge estimates one token per four uncompressed record bytes, rounded
    /// up. Supply counts from the target tokenizer for a model-specific limit.
    ///
    /// Stop before exceeding the token budget, 4 MiB of decoded records and
    /// metadata, or 2,048 entities. An oversized head yields an empty window.
    /// The response includes the cutoff reason and each entity's charge.
    pub fn context(&self, id: Uuid, tokens: Option<u64>) -> Result<Value> {
        let budget = tokens.unwrap_or(400_000);
        require(budget > 0, "tokens must be positive")?;
        let tx = self.db.begin_read()?;
        let s = session(&tx, id)?;
        let nodes = tx.open_table(order::NODES)?;
        let events = tx.open_table(EVENTS)?;
        let meta = tx.open_table(metadata::META)?;
        let mut rows = Vec::new();
        let mut tokens = 0;
        let mut estimated = 0usize;
        let mut bytes = 0;
        let mut previous = None;
        let mut end = s.tree.len;
        // Walk back in small pages. The first excluded row gives the real
        // predecessor, which can differ from the parent after an insertion.
        let cutoff = 'scan: loop {
            if end == 0 {
                break None;
            }
            let start = end.saturating_sub(100);
            for seq in s.tree.page(&nodes, start, end)?.into_iter().rev() {
                let raw = events.get(seq)?.context("missing event")?;
                let (mut row, size) = PageRow::read(raw.value(), seq, Some(&meta))?;
                let count = row
                    .meta
                    .1
                    .get("tokenCount")
                    .and_then(Value::as_u64)
                    .filter(|&n| n > 0);
                let charge = count.unwrap_or_else(|| u64::from(row.event.loc.len).div_ceil(4));
                let reason = if rows.len() == 2048 {
                    Some("entities")
                } else if size + bytes > 4 << 20 {
                    Some("bytes")
                } else if charge > budget - tokens {
                    Some("tokens")
                } else {
                    None
                };
                if reason.is_some() {
                    previous = Some(row.event.id);
                    break 'scan reason;
                }
                row.charge = Some((charge, count.is_none()));
                rows.push(row);
                estimated += usize::from(count.is_none());
                tokens += charge;
                bytes += size;
            }
            end = start;
        };
        drop((events, meta, nodes, tx));
        rows.reverse();
        let after = s.depth - rows.len() as u64;
        let mut out = json!({
            "session_id":id, "revision":s.revision, "depth":s.depth, "head":s.head,
            "budget":budget, "tokens":tokens, "estimated_entities":estimated, "cutoff":cutoff
        });
        out["entities"] =
            Value::Array(self.load_page(id, s.revision, after, previous, rows, false)?);
        Ok(out)
    }
    /// Pin session order across calls with a session revision. Shared metadata
    /// still reflects the snapshot of each read. A page stops at the decoded
    /// byte budget but always returns at least one event when available, so
    /// a client can progress past an oversized record. Summary mode avoids
    /// transcript reads.
    pub fn history_at(
        &self,
        id: Uuid,
        revision: Option<u64>,
        after: u64,
        limit: usize,
        bytes: usize,
        summary: bool,
    ) -> Result<Vec<Value>> {
        self.page(id, revision, after, limit, bytes, summary, false)
    }
    /// Read by depth on an append-only session. Switch to [`Self::changes`]
    /// if an edit makes depth alone insufficient to resume.
    pub fn stream_page(
        &self,
        id: Uuid,
        after: u64,
        limit: usize,
        bytes: usize,
        summary: bool,
    ) -> Result<Vec<Value>> {
        self.page(id, None, after, limit, bytes, summary, true)
    }
    #[allow(clippy::too_many_arguments)]
    fn page(
        &self,
        id: Uuid,
        revision: Option<u64>,
        after: u64,
        limit: usize,
        bytes: usize,
        summary: bool,
        stream: bool,
    ) -> Result<Vec<Value>> {
        check_limit(limit)?;
        let tx = self.db.begin_read()?;
        let s = session(&tx, id)?;
        if stream && s.edited {
            return Err(Fault::Conflict("resync using the change stream").into());
        }
        let root = match revision {
            None => s.tree,
            Some(r) => order::get(&tx.open_table(order::ROOTS)?, id, r)?,
        };
        if after >= root.len {
            return Ok(vec![]);
        }
        let hi = root.len.min(after.saturating_add(limit as u64));
        let seqs = root.page(&tx.open_table(order::NODES)?, after.saturating_sub(1), hi)?;
        let events = tx.open_table(EVENTS)?;
        let meta = if summary {
            None
        } else {
            Some(tx.open_table(metadata::META)?)
        };
        let entries = if summary {
            preview::read(&tx, id)?
        } else {
            Vec::new()
        };
        let mut rows = Vec::with_capacity((hi - after) as usize);
        let mut used = 0;
        let mut previous = None;
        for (i, seq) in seqs.into_iter().enumerate() {
            let bytes_row = events.get(seq)?.context("missing event")?;
            if i == 0 && after > 0 {
                previous = Some(Record::identity(bytes_row.value())?.0);
                continue;
            }
            let (mut row, size) = PageRow::read(bytes_row.value(), seq, meta.as_ref())?;
            if !summary {
                used += size;
                if used > bytes && !rows.is_empty() {
                    break;
                }
            }
            row.preview = preview::lookup(&entries, seq).cloned();
            rows.push(row);
        }
        drop((events, meta, tx));
        self.load_page(
            id,
            revision.unwrap_or(s.revision),
            after,
            previous,
            rows,
            summary,
        )
    }
    fn load_page(
        &self,
        id: Uuid,
        revision: u64,
        after: u64,
        mut previous: Option<Uuid>,
        rows: Vec<PageRow>,
        summary: bool,
    ) -> Result<Vec<Value>> {
        let mut reader = Reader::default();
        let mut out = Vec::with_capacity(rows.len());
        let mut rows = rows.into_iter();
        while let Some(row) = rows.next() {
            let mut value =
                row.event
                    .summary_at(id, after + out.len() as u64 + 1, row.preview.as_ref());
            if !summary {
                // Only rows that made the page's byte and count limits can
                // participate in a combined archive read.
                let following = rows.as_slice().iter().map(|r| r.event.loc);
                let fields = reader.page_body(&self.log, row.event.loc, following)?;
                add_body(&mut value, fields, row.meta);
            }
            if let Some((tokens, estimated)) = row.charge {
                value["tokens"] = json!(tokens);
                value["estimated"] = json!(estimated);
            }
            value["predecessor"] = json!(previous);
            value["revision"] = json!(revision);
            previous = Some(row.event.id);
            out.push(value);
        }
        Ok(out)
    }
    /// List creations, appends, insertions, metadata patches and session updates
    /// after a workspace cursor. Resume at the last returned cursor. A multi-event
    /// batch emits one change, so cursor values can have gaps.
    pub fn changes(&self, after: u64, limit: usize) -> Result<Vec<Value>> {
        check_limit(limit)?;
        let tx = self.db.begin_read()?;
        let extra = tx.open_table(metadata::EXTRA)?;
        let changes = tx.open_table(CHANGES)?;
        if after == u64::MAX {
            return Ok(vec![]);
        }
        changes
            .range(after + 1..)?
            .take(limit)
            .map(|item| {
                let (cursor, change) = item?;
                let (id, first, through) = change.value();
                let mut out=if let Some(b)=extra.get(cursor.value())?{
                    serde_json::from_slice(b.value())?
                }else{
                    json!({"kind":if first==0{"created"}else{"appended"},"first":first,"through":through,"revision":cursor.value()})
                };
                out["session_id"]=json!(Uuid::from_u128(id));
                out["cursor"]=json!(cursor.value());
                Ok(out)
            })
            .collect()
    }

    /// Check the catalog, keyword tree structure and reachable transcript
    /// frames, including archived ones. Uses a single snapshot and bounded
    /// memory. Does not regenerate keyword terms or embeddings.
    pub fn verify(&self) -> Result<u64> {
        let tx = self.db.begin_read()?;
        postings::verify(&tx)?;
        let events = tx.open_table(EVENTS)?;
        let nodes = tx.open_table(order::NODES)?;
        let roots = tx.open_table(order::ROOTS)?;
        let ids = tx.open_table(IDS)?;
        let sessions = tx.open_table(SESSIONS)?;
        let vectors = tx.open_table(VECTORS)?;
        let activity = tx.open_table(ACTIVITY)?;
        let waiting = tx.open_table(WAITING)?;
        let scoped = tx.open_table(metadata::FEED)?;
        let mut scoped_count = 0;
        let mut vector_count = 0;
        let mut waiting_count = 0;
        // Check the committed summaries as well as the event's birth position.
        // A fork can have no events of its own and still have a damaged root.
        for entry in sessions.iter()? {
            let (key, bytes) = entry?;
            let s: Session = unpack(bytes.value())?;
            let sid = key.value();
            ensure!(
                sid == s.id.as_u128() && s.depth == s.tree.len && s.inherited <= s.depth,
                "invalid session summary"
            );
            ensure!(
                order::get(&roots, s.id, s.revision)? == s.tree,
                "session revision mismatch"
            );
            let mut tail = s.tree.page(
                &nodes,
                s.depth.saturating_sub(preview::LIMIT as u64),
                s.depth,
            )?;
            tail.reverse();
            ensure!(s.latest == tail, "invalid session previews");
            preview::verify(&tx, &s)?;
            let head = match s.latest.first() {
                Some(seq) => Some(
                    unpack::<Record>(events.get(*seq)?.context("missing session head")?.value())?
                        .id,
                ),
                None => None,
            };
            ensure!(head == s.head, "invalid session head");
            let k = (s.updated, sid);
            ensure!(activity.get(k)?.is_some(), "missing activity entry");
            for key in metadata::feed_keys(&s) {
                ensure!(scoped.get(key)?.is_some(), "missing scoped feed entry");
                scoped_count += 1;
            }
            if s.state == State::Waiting {
                waiting_count += 1;
                ensure!(waiting.get(k)?.is_some(), "missing waiting entry");
            }
        }
        ensure!(
            activity.len()? == sessions.len()?
                && waiting.len()? == waiting_count
                && scoped.len()? == scoped_count,
            "stale feed entry"
        );
        // Merge the two ordered streams. Session edits can leave sequence
        // gaps between batches, never inside a batch.
        let batch_table = tx.open_table(metadata::BATCHES)?;
        let mut batches = batch_table.iter()?;
        let (mut prev, mut end) = (0, 0);
        let (mut max, mut seen) = (i64::MIN, i64::MIN);
        let locations = events.iter()?.map(|item| {
            let (seq, bytes) = item?;
            let row: Record = unpack(bytes.value())?;
            if prev == end {
                let (last, batch) = batches.next().context("missing content batch")??;
                let (at, first) = batch.value();
                end = last.value();
                ensure!(
                    first == seq.value() && first > 0 && first <= end && end - first < 100,
                    "invalid content batch"
                );
                max = at;
                seen = i64::MIN;
            } else {
                ensure!(seq.value() == prev + 1, "gap in content batch");
            }
            prev = seq.value();
            seen = seen.max(row.at);
            ensure!(prev != end || seen == max, "invalid content batch time");
            ensure!(
                ids.get(row.id.as_u128())?.context("missing id")?.value() == seq.value(),
                "bad id index"
            );
            let sid = row.session.as_u128();
            let birth = roots
                .range((sid, seq.value())..=(sid, u64::MAX))?
                .next()
                .context("missing birth revision")??;
            ensure!(birth.0.value().1 == end, "invalid content batch revision");
            let tree: order::Tree = unpack(birth.1.value())?;
            ensure!(
                row.depth > 0 && tree.page(&nodes, row.depth - 1, row.depth)? == [seq.value()],
                "bad order"
            );
            if row.vector {
                let v = vectors
                    .get((row.at, seq.value()))?
                    .context("missing indexed vector")?;
                vector::verify_vector(v.value())?;
                vector_count += 1;
            }
            Ok(row.loc)
        });
        let count = Reader::verify_bodies(&self.log, &manifest(&tx)?, locations)?;
        ensure!(
            prev == end && batches.next().transpose()?.is_none(),
            "incomplete or orphan content batch"
        );
        ensure!(
            ids.len()? == count && vectors.len()? == vector_count,
            "orphan ID or vector"
        );
        metadata::verify(&tx)?;
        indexing::verify(&tx)?;
        vector::verify_sketches(&tx, vector_count)?;
        Ok(count)
    }
}
