//! A query plan pinned to the same redb snapshot as the retrieval indexes.
//! Session membership is represented by ranges, never copied onto entities.

use crate::{
    model::{Fault, Mode, Search, Session, require},
    session::{metadata, order},
    storage::{EVENTS, SESSIONS, VECTORS, unpack},
};
use anyhow::{Context, Result, ensure};
use redb::{ReadTransaction, ReadableTable, ReadableTableMetadata};
use roaring::RoaringBitmap;
use serde_json::json;
use std::collections::BTreeMap;
use uuid::Uuid;

const DIRECT: u64 = 4096;
const MAX_DIRECT: u64 = 65536;
const MAX_RANGES: usize = 262144;
const MAX_BYTES: usize = 16 << 20;

#[derive(Clone, Copy)]
struct Span {
    start: u64,
    end: u64,
    max_end: u64,
    session: Uuid,
    revision: u64,
    offset: u64,
}
#[derive(Default)]
pub(crate) struct Plan {
    fields: Option<BTreeMap<u64, RoaringBitmap>>,
    scoped: bool,
    spans: Vec<Span>,
    pub small: Option<Vec<u64>>,
}
pub(crate) enum Coverage {
    Empty,
    Partial,
    All,
}
impl Plan {
    pub fn keys(q: &Search) -> Result<Vec<Vec<u8>>> {
        require(q.filters.len() <= 16, "too many filters")?;
        for s in [&q.org_id, &q.owner_id, &q.author_id].into_iter().flatten() {
            metadata::identity(s)?
        }
        // Validate every predicate before doing I/O, including those that
        // would be skipped after an empty intersection. Only copy bounded
        // scalar keys, never an arbitrary caller-supplied JSON subtree.
        let mut keys = Vec::with_capacity(q.filters.len() + 1);
        for (name, value) in &q.filters {
            keys.push(
                metadata::key(name, value)
                    .ok_or(Fault::Invalid("expected indexed scalar filter"))?,
            );
        }
        if let Some(a) = &q.author_id {
            require(
                !q.filters.contains_key("authorId"),
                "duplicate author filter",
            )?;
            keys.push(metadata::key("authorId", &json!(a)).context("invalid author key")?);
        }
        Ok(keys)
    }

    pub fn new(tx: &ReadTransaction, q: &Search, keys: &[Vec<u8>]) -> Result<Self> {
        let mut plan = Self {
            scoped: q.org_id.is_some() || q.owner_id.is_some(),
            ..Self::default()
        };
        let mut total = 0u64;
        if plan.scoped {
            let a = q.org_id.as_deref().unwrap_or("");
            let b = q.owner_id.as_deref().unwrap_or("");
            let nodes = tx.open_table(order::NODES)?;
            let sessions = tx.open_table(SESSIONS)?;
            for item in tx
                .open_table(metadata::FEED)?
                .range((a, b, i64::MIN, 0)..=(a, b, i64::MAX, u128::MAX))?
            {
                let id = item?.0.value().3;
                let s: Session =
                    unpack(sessions.get(id)?.context("missing scoped session")?.value())?;
                let mut offset = 0;
                s.tree.visit(&nodes, 0, s.depth, &mut |start, n| {
                    require(
                        plan.spans.len() < MAX_RANGES,
                        "too many session ranges, narrow the workspace",
                    )?;
                    plan.spans.push(Span {
                        start,
                        end: start.checked_add(n).context("invalid session range")?,
                        max_end: 0,
                        session: s.id,
                        revision: s.revision,
                        offset,
                    });
                    offset += n;
                    total = total.saturating_add(n);
                    Ok(())
                })?;
            }
            plan.spans.sort_unstable_by_key(|s| (s.start, s.session));
            let mut end = 0;
            for span in &mut plan.spans {
                end = end.max(span.end);
                span.max_end = end;
            }
        }
        if !keys.is_empty() {
            plan.fields = Some(plan.intersect_fields(tx, keys, MAX_BYTES)?);
        }
        // Keep the ID list within 512 KiB. Sparse selections can jump
        // directly to batches even for keyword or hybrid queries.
        let direct = if plan.fields.is_some() || plan.scoped {
            let sparse = tx.open_table(EVENTS)?.len()? / 512;
            // Long session ranges can also beat a full cosine scan. Keep
            // lexical, time-bounded and signature scans on their own paths.
            let exact = if plan.prefer_vector_ranges(q, total) {
                tx.open_table(VECTORS)?.len()? / 6
            } else {
                0
            };
            sparse.max(exact).clamp(DIRECT, MAX_DIRECT)
        } else {
            DIRECT
        };
        if let Some(set) = &plan.fields
            && set.values().map(RoaringBitmap::len).sum::<u64>() <= direct
        {
            plan.small = Some(
                set.iter()
                    .flat_map(|(&block, rows)| {
                        rows.iter().map(move |r| (block << 16) + u64::from(r))
                    })
                    .collect(),
            );
        } else if plan.fields.is_none() && plan.scoped && total <= direct {
            let mut ids = plan
                .spans
                .iter()
                .flat_map(|s| s.start..s.end)
                .collect::<Vec<_>>();
            ids.sort_unstable();
            ids.dedup();
            plan.small = Some(ids);
        }
        Ok(plan)
    }

    fn prefer_vector_ranges(&self, q: &Search, total: u64) -> bool {
        self.fields.is_none()
            && total > DIRECT
            && total >= 4 * self.spans.len() as u64
            && q.embedding.is_some()
            && (q.mode == Mode::Semantic || q.q.is_empty())
            && q.vector_candidates.is_none()
            && q.before.is_none()
    }

    // Walk only blocks touched by this scope. Intersect other predicates
    // one block at a time, retaining only the final result in memory.
    fn intersect_fields(
        &self,
        tx: &ReadTransaction,
        keys: &[Vec<u8>],
        budget: usize,
    ) -> Result<BTreeMap<u64, RoaringBitmap>> {
        let index = tx.open_table(metadata::FIELDS)?;
        let mut matches = BTreeMap::new();
        let mut used = vec![0; keys.len()];
        let mut decode = |i: usize, data: &[u8]| -> Result<RoaringBitmap> {
            used[i] += data.len() + 64;
            require(
                used[i] <= budget,
                "filter exceeds bitmap budget, narrow the workspace",
            )?;
            let rows = RoaringBitmap::deserialize_from(data)?;
            ensure!(rows.max().is_none_or(|r| r < 65536), "invalid bitmap row");
            Ok(rows)
        };
        let first = keys[0].as_slice();
        let mut scan = |lo, hi| -> Result<()> {
            'block: for entry in index.range((first, lo)..=(first, hi))? {
                let (key, data) = entry?;
                let block = key.value().1;
                ensure!(block <= u64::MAX >> 16, "invalid bitmap block");
                let mut rows = decode(0, data.value())?;
                if self.scoped {
                    self.restrict(block, &mut rows);
                }
                for (i, key) in keys.iter().enumerate().skip(1) {
                    if rows.is_empty() {
                        continue 'block;
                    }
                    let Some(data) = index.get((key.as_slice(), block))? else {
                        continue 'block;
                    };
                    rows &= decode(i, data.value())?;
                }
                if !rows.is_empty() {
                    matches.insert(block, rows);
                }
            }
            Ok(())
        };
        if self.scoped {
            // Sorted spans can overlap across forks. Charge a block only once.
            let mut next = 0;
            for span in &self.spans {
                let lo = next.max(span.start >> 16);
                let hi = (span.end - 1) >> 16;
                if lo <= hi {
                    scan(lo, hi)?;
                    next = hi + 1;
                }
            }
        } else {
            scan(0, u64::MAX)?;
        }
        Ok(matches)
    }

    // A shared block can contain events from several owners. Keep exactly
    // the union of matching occurrences before probing the next predicate.
    fn restrict(&self, block: u64, rows: &mut RoaringBitmap) {
        let base = block << 16;
        let first = self.spans.partition_point(|s| s.max_end <= base);
        let mut mask = RoaringBitmap::new();
        let mut covered = 0;
        for span in &self.spans[first..] {
            let lo = span.start.saturating_sub(base).max(covered);
            if lo >= 65536 {
                break;
            }
            let hi = span.end.saturating_sub(base).min(65536);
            if lo == 0 && hi == 65536 {
                return;
            }
            if lo < hi {
                mask.insert_range(lo as u32..hi as u32);
                covered = hi;
            }
        }
        *rows &= mask;
    }
    fn until(&self, seq: u64) -> usize {
        self.spans.partition_point(|s| s.start <= seq)
    }
    pub fn allowed(&self, seq: u64) -> bool {
        // intersect_fields already masked these rows to the union of
        // scoped spans, including gaps and shared prefixes.
        if let Some(fields) = &self.fields {
            return fields
                .get(&(seq >> 16))
                .is_some_and(|b| b.contains((seq & 65535) as u32));
        }
        if !self.scoped {
            return true;
        }
        let i = self.until(seq);
        i > 0 && self.spans[i - 1].max_end > seq
    }
    // The longest prefix end also accounts for overlapping forks. A gap
    // ends at the next span, even when vectors arrive out of order.
    fn interval(&self, seq: u64) -> (std::ops::Range<u64>, bool) {
        let i = self.until(seq);
        let mut end = 0;
        if i > 0 {
            let span = &self.spans[i - 1];
            end = span.max_end;
            if seq < end {
                return (span.start..end, true);
            }
        }
        (end..self.spans.get(i).map_or(u64::MAX, |s| s.start), false)
    }
    // A conservative classification of an inclusive sequence range. A
    // partial answer always falls back to per-row checks in this snapshot.
    pub fn coverage(&self, lo: u64, hi: u64) -> Coverage {
        if let Some(fields) = &self.fields {
            let (first, last) = (lo >> 16, hi >> 16);
            let Some((_, bits)) = fields.range(first..=last).next() else {
                return Coverage::Empty;
            };
            if first == last {
                let range = (lo & 65535) as u32..=(hi & 65535) as u32;
                if bits.range(range.clone()).next().is_none() {
                    return Coverage::Empty;
                }
                if bits.contains_range(range) {
                    return Coverage::All;
                }
            }
            return Coverage::Partial;
        }
        if !self.scoped {
            return Coverage::All;
        }
        let (span, allowed) = self.interval(lo);
        if hi >= span.end {
            Coverage::Partial
        } else if allowed {
            Coverage::All
        } else {
            Coverage::Empty
        }
    }
    // Adjacent signatures usually share a bitmap block, span or gap.
    pub fn membership(&self) -> impl FnMut(u64) -> bool + '_ {
        let mut block = u64::MAX;
        let mut bits = None;
        let (mut covered, mut allowed) = (0..0, false);
        move |seq| {
            if let Some(fields) = &self.fields {
                if block != seq >> 16 {
                    block = seq >> 16;
                    bits = fields.get(&block);
                }
                return bits.is_some_and(|b| b.contains((seq & 65535) as u32));
            }
            if !self.scoped {
                return true;
            }
            if !covered.contains(&seq) {
                (covered, allowed) = self.interval(seq);
            }
            allowed
        }
    }
    pub fn occurrences(&self, seq: u64) -> impl Iterator<Item = (Uuid, u64, u64)> + '_ {
        self.spans[..self.until(seq)]
            .iter()
            .rev()
            .take_while(move |s| s.max_end > seq)
            .filter(move |s| s.end > seq)
            .map(move |s| (s.session, s.revision, s.offset + (seq - s.start) + 1))
    }
    pub fn titles(&self) -> bool {
        self.fields.is_none()
    }
    pub fn scoped(&self) -> bool {
        self.scoped
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{DIM, Engine, model::date};
    use redb::ReadableDatabase;

    #[test]
    fn vector_range_optimization_does_not_expand_lexical_or_signature_probes() {
        let plan = Plan {
            scoped: true,
            ..Default::default()
        };
        let mut q = Search {
            embedding: Some(vec![1.; DIM]),
            ..Default::default()
        };
        assert!(plan.prefer_vector_ranges(&q, 5000));
        q.q = "rare".into();
        assert!(!plan.prefer_vector_ranges(&q, 5000));
        q.mode = Mode::Semantic;
        assert!(plan.prefer_vector_ranges(&q, 5000));
        q.vector_candidates = Some(1024);
        assert!(!plan.prefer_vector_ranges(&q, 5000));
        q.vector_candidates = None;
        q.before = Some(date(1000));
        assert!(!plan.prefer_vector_ranges(&q, 5000));
    }

    #[test]
    fn scoped_fields_skip_unrelated_blocks_and_same_block_neighbors() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let db = Engine::open(tmp.path())?;
        let tx = db.db.begin_write()?;
        let shared = metadata::key("tag", &json!(true)).unwrap();
        let other = metadata::key("type", &json!("test")).unwrap();
        let mut dense = Vec::new();
        (0..65536u32)
            .collect::<RoaringBitmap>()
            .serialize_into(&mut dense)?;
        let mut sparse = Vec::new();
        [0, 3, 6]
            .into_iter()
            .collect::<RoaringBitmap>()
            .serialize_into(&mut sparse)?;
        {
            let mut table = tx.open_table(metadata::FIELDS)?;
            for block in 0..=4 {
                table.insert((shared.as_slice(), block), dense.as_slice())?;
                table.insert((other.as_slice(), block), sparse.as_slice())?;
            }
        }
        tx.commit()?;
        let read = db.db.begin_read()?;
        let keys = [shared, other];
        let budget = 2 * (dense.len() + 64);
        let mut plan = Plan::default();
        assert!(plan.intersect_fields(&read, &keys, budget).is_err());
        plan.scoped = true;
        assert!(plan.intersect_fields(&read, &keys, 0)?.is_empty());
        // Spans cross block 0 into 1 and overlap across a fork. Leave a
        // hole for another owner's row at offset 3 in the shared block.
        let mut max_end = 0;
        for (start, end) in [(65530, 65539), (65534, 65538), (65542, 65543)] {
            max_end = max_end.max(end);
            plan.spans.push(Span {
                start,
                end,
                max_end,
                session: Uuid::nil(),
                revision: 0,
                offset: 0,
            });
        }
        let hits = plan.intersect_fields(&read, &keys, budget)?;
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[&1].iter().collect::<Vec<_>>(), [0, 6]);
        // The first predicate has no matching rows in block 0's scope.
        // A second, dense field must not consume any budget there.
        plan.spans.truncate(1);
        plan.spans[0].end = 65536;
        plan.spans[0].max_end = 65536;
        let mut reversed = keys;
        reversed.reverse();
        assert!(
            plan.intersect_fields(&read, &reversed, sparse.len() + 64)?
                .is_empty()
        );
        Ok(())
    }

    #[test]
    fn empty_scope_still_validates_all_predicates() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let db = Engine::open(tmp.path())?;
        let tx = db.db.begin_read()?;
        let mut q = Search {
            owner_id: Some("absent".into()),
            ..Default::default()
        };
        q.filters.insert("active".into(), json!(true));
        let plan = Plan::new(&tx, &q, &Plan::keys(&q)?)?;
        assert!(!plan.titles());
        assert_eq!(plan.small, Some(Vec::new()));
        q.filters.insert("bad".into(), json!([1]));
        assert!(Plan::keys(&q).is_err());
        q.filters.remove("bad");
        q.filters.insert("authorId".into(), json!("one"));
        q.author_id = Some("two".into());
        assert!(Plan::keys(&q).is_err());
        Ok(())
    }

    #[test]
    fn cached_membership_matches_random_probes_across_overlaps_and_gaps() {
        let mut plan = Plan {
            scoped: true,
            ..Default::default()
        };
        let mut max_end = 0;
        for (start, end) in [(3, 34), (8, 11), (12, 19), (35, 66000), (131070, 150000)] {
            max_end = max_end.max(end);
            plan.spans.push(Span {
                start,
                end,
                max_end,
                offset: 0,
                session: Uuid::nil(),
                revision: 0,
            });
        }
        let fields = [
            (0, (0..65536).step_by(2).collect()),
            (2, (0..100).collect()),
        ];
        let mut fields = BTreeMap::from(fields);
        for (block, rows) in &mut fields {
            plan.restrict(*block, rows);
        }
        for filter in [None, Some(fields)] {
            plan.fields = filter;
            let mut check = plan.membership();
            for lo in [0, 3, 10, 11, 18, 34, 35, 65535, 65536, 131070, 150000] {
                for hi in [lo, lo + 1, lo + 59, lo + 65536] {
                    match plan.coverage(lo, hi) {
                        Coverage::Empty => assert!(!(lo..=hi).any(|s| plan.allowed(s))),
                        Coverage::All => assert!((lo..=hi).all(|s| plan.allowed(s))),
                        Coverage::Partial => {}
                    }
                }
            }
            for i in 0..160000u64 {
                for seq in [i, (i * 48371) % 160001, 160000 - i] {
                    let in_span = plan.spans.iter().any(|s| (s.start..s.end).contains(&seq));
                    let in_field = plan.fields.is_none()
                        || (seq < 65536 && seq % 2 == 0)
                        || (131072..131172).contains(&seq);
                    assert_eq!(plan.allowed(seq), in_span && in_field, "at {seq}");
                    assert_eq!(check(seq), in_span && in_field, "at {seq}");
                }
            }
        }
    }
}
