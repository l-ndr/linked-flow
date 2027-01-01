//! Metadata is the mutable part of an event: its own revision, typed filter
//! memberships and text postings, apart from the immutable body. Session
//! scope (organization, owner, state) and the feeds that list it live here too.

#[cfg(test)]
use crate::model::{Start, Write};
use crate::{
    engine::Engine,
    model::{Fault, Manifest, Patch, Record, Session, State, Update, now, require},
    search,
    search::postings,
    session::{load_session, order, publish_session},
    storage::{ACTIVITY, CHANGES, EVENTS, IDS, WAITING, unpack},
};
use anyhow::{Context, Result, ensure};
use redb::{ReadTransaction, ReadableTable, TableDefinition as Def, WriteTransaction};
use roaring::RoaringBitmap;
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashSet};
use uuid::Uuid;

pub(crate) const META: Def<u64, (u64, &[u8])> = Def::new("metadata");
pub(crate) const FIELDS: Def<(&[u8], u64), &[u8]> = Def::new("fields");
pub(crate) const FEED: Def<(&str, &str, i64, u128), ()> = Def::new("scoped_feed");
pub(crate) const EXTRA: Def<u64, &[u8]> = Def::new("change_details");
pub(crate) const BATCHES: Def<u64, (i64, u64)> = Def::new("content_batches");
pub(crate) const OPERATIONS: Def<(u128, &str), &[u8]> = Def::new("insert_operations");
pub(crate) const META_TERMS: postings::Lexicon<'static> = Def::new("metadata_terms");
pub(crate) fn init(tx: &WriteTransaction) -> Result<()> {
    tx.open_table(META)?;
    tx.open_table(FIELDS)?;
    tx.open_table(FEED)?;
    tx.open_table(EXTRA)?;
    tx.open_table(BATCHES)?;
    tx.open_table(OPERATIONS)?;
    tx.open_table(META_TERMS)?;
    tx.open_table(order::ROOTS)?;
    tx.open_table(order::NODES)?;
    Ok(())
}
pub(crate) fn identity(s: &str) -> Result<()> {
    require(
        !s.trim().is_empty() && s.len() <= 128,
        "expected a nonempty ID up to 128 bytes",
    )
}
pub(crate) fn validate(v: &Value) -> Result<()> {
    require(
        v.is_object() && serde_json::to_vec(v)?.len() <= 4096,
        "invalid metadata",
    )?;
    if let Some(id) = v.get("authorId") {
        identity(
            id.as_str()
                .ok_or(Fault::Invalid("authorId must be a string"))?,
        )?;
    }
    Ok(())
}
pub(crate) fn key(name: &str, v: &Value) -> Option<Vec<u8>> {
    if name.len() > 64
        || v.is_array()
        || v.is_object()
        || v.is_null()
        || v.as_str().is_some_and(|s| s.len() > 256)
    {
        return None;
    }
    serde_json::to_vec(&(name, v)).ok()
}
fn fields(meta: &Value) -> impl Iterator<Item = Vec<u8>> + '_ {
    meta.as_object()
        .into_iter()
        .flatten()
        .filter_map(|(k, v)| key(k, v))
}
// One independent Roaring container per field/value and 65,536 sequence
// numbers. Sparse keys stay sorted u16 arrays, dense keys use bitsets.
type BlockEdits = BTreeMap<(Vec<u8>, u64), Vec<(u32, bool)>>;
#[derive(Default)]
pub(crate) struct Edits(BlockEdits);
impl Edits {
    fn change(&mut self, k: Vec<u8>, seq: u64, on: bool) {
        self.0
            .entry((k, seq >> 16))
            .or_default()
            .push(((seq & 65535) as u32, on));
    }
    pub fn add(&mut self, seq: u64, meta: &Value) {
        for k in fields(meta) {
            self.change(k, seq, true)
        }
    }
    pub fn flush(self, tx: &WriteTransaction) -> Result<()> {
        if self.0.is_empty() {
            return Ok(());
        }
        let mut table = tx.open_table(FIELDS)?;
        let mut bytes = Vec::new();
        for ((key, block), updates) in self.0 {
            let k = (key.as_slice(), block);
            let mut bits = table
                .get(k)?
                .map(|b| RoaringBitmap::deserialize_from(b.value()))
                .transpose()?
                .unwrap_or_default();
            for (pos, on) in updates {
                if on {
                    bits.insert(pos);
                } else {
                    bits.remove(pos);
                }
            }
            if bits.is_empty() {
                table.remove(k)?;
            } else {
                bytes.clear();
                bits.serialize_into(&mut bytes)?;
                table.insert(k, bytes.as_slice())?;
            }
        }
        Ok(())
    }
}
pub(crate) fn feed_keys(s: &Session) -> impl Iterator<Item = (&str, &str, i64, u128)> {
    let org = s.org_id.as_deref().unwrap_or("");
    let owner = s.owner_id.as_deref().unwrap_or("");
    [
        (org, "", !org.is_empty()),
        ("", owner, !owner.is_empty()),
        (org, owner, !org.is_empty() && !owner.is_empty()),
    ]
    .into_iter()
    .filter_map(move |(a, b, on)| on.then_some((a, b, s.updated, s.id.as_u128())))
}
pub(crate) fn feed(tx: &WriteTransaction, s: &Session, add: bool) -> Result<()> {
    if s.org_id.is_none() && s.owner_id.is_none() {
        return Ok(());
    }
    let mut table = tx.open_table(FEED)?;
    for k in feed_keys(s) {
        if add {
            table.insert(k, ())?;
        } else {
            table.remove(k)?;
        }
    }
    Ok(())
}

pub(crate) fn verify(tx: &ReadTransaction) -> Result<()> {
    let events = tx.open_table(EVENTS)?;
    let details = tx.open_table(EXTRA)?;
    let index = tx.open_table(FIELDS)?;
    // Rows arrive in sequence order. Reuse hot 64K blocks without
    // materializing every filter, even on high-cardinality metadata.
    let mut cache = lru::LruCache::new(std::num::NonZeroUsize::new(64).unwrap());
    let mut expected = 0u64;
    for item in tx.open_table(META)?.iter()? {
        let (key, value) = item?;
        let seq = key.value();
        let (revision, bytes) = value.value();
        let meta: Value = serde_json::from_slice(bytes).context("invalid stored metadata")?;
        ensure!(meta.is_object(), "expected a metadata object");
        let event = events.get(seq)?.context("orphan metadata")?;
        for field in fields(&meta) {
            let rows = cache.try_get_or_insert_with_key(
                (field, seq >> 16),
                |(field, block)| -> Result<_> {
                    let data = index
                        .get((field.as_slice(), *block))?
                        .context("missing metadata filter block")?;
                    Ok(RoaringBitmap::deserialize_from(data.value())?)
                },
            )?;
            ensure!(
                rows.contains((seq & 65535) as u32),
                "missing metadata filter entry"
            );
            expected += 1;
        }
        if revision != 0 {
            let row: Record = unpack(event.value())?;
            let detail = details.get(revision)?.context("missing metadata change")?;
            let change: Value = serde_json::from_slice(detail.value())?;
            ensure!(
                revision > seq
                    && change["kind"] == "metadata"
                    && change["entity_id"] == json!(row.id)
                    && change["metadata_revision"] == revision,
                "metadata revision mismatch"
            );
        }
    }
    // Every expected membership was present exactly once. Comparing the
    // total catches stale bits left behind by earlier metadata patches.
    let mut indexed = 0u64;
    for entry in index.iter()? {
        let rows = RoaringBitmap::deserialize_from(entry?.1.value())?;
        ensure!(!rows.is_empty(), "empty metadata filter block");
        indexed = indexed
            .checked_add(rows.len())
            .context("invalid filter cardinality")?;
    }
    ensure!(indexed == expected, "stale metadata filter entry");
    Ok(())
}

impl Engine {
    /// Offline repair of scalar filter bitmaps from authoritative metadata.
    /// The old index remains visible until the replacement commits.
    pub fn rebuild_filters(&mut self) -> Result<u64> {
        let writer = self.writer.get_mut();
        writer.ready()?;
        let tx = self.db.begin_write()?;
        tx.delete_table(FIELDS)?;
        tx.open_table(FIELDS)?;
        let mut edits = Edits::default();
        let mut count = 0u64;
        for entry in tx.open_table(META)?.iter()? {
            let (key, data) = entry?;
            let meta: Value = serde_json::from_slice(data.value().1)?;
            ensure!(meta.is_object(), "expected a metadata object");
            edits.add(key.value(), &meta);
            count += 1;
            if count.is_multiple_of(256) {
                std::mem::take(&mut edits).flush(&tx)?;
            }
        }
        edits.flush(&tx)?;
        writer.commit(tx)?;
        Ok(count)
    }
}
pub(crate) fn remove_activity(tx: &WriteTransaction, s: &Session) -> Result<()> {
    let key = (s.updated, s.id.as_u128());
    tx.open_table(ACTIVITY)?.remove(key)?;
    if s.state == State::Waiting {
        tx.open_table(WAITING)?.remove(key)?;
    }
    feed(tx, s, false)
}
pub(crate) fn detail(tx: &WriteTransaction, cursor: u64, change: Value) -> Result<()> {
    tx.open_table(EXTRA)?
        .insert(cursor, serde_json::to_vec(&change)?.as_slice())?;
    Ok(())
}
pub(crate) fn read(tx: &ReadTransaction, seq: u64) -> Result<(u64, Value)> {
    match tx.open_table(META)?.get(seq)? {
        Some(v) => {
            let (rev, bytes) = v.value();
            Ok((rev, serde_json::from_slice(bytes)?))
        }
        None => Ok((0, json!({}))),
    }
}
pub(crate) fn patch(tx: &WriteTransaction, m: &mut Manifest, id: Uuid, p: Patch) -> Result<Value> {
    let seq = tx
        .open_table(IDS)?
        .get(id.as_u128())?
        .ok_or(Fault::Missing("entity"))?
        .value();
    let row: Record = unpack(
        tx.open_table(EVENTS)?
            .get(seq)?
            .context("missing record")?
            .value(),
    )?;
    let mut table = tx.open_table(META)?;
    let (rev, old) = match table.get(seq)? {
        None => (0, json!({})),
        Some(b) => {
            let (rev, data) = b.value();
            (rev, serde_json::from_slice(data)?)
        }
    };
    if rev != p.expected_revision {
        return Err(Fault::Conflict("metadata revision changed").into());
    }
    let mut meta = old.clone();
    let map = meta.as_object_mut().context("bad metadata")?;
    for (k, v) in p
        .meta
        .as_object()
        .ok_or(Fault::Invalid("expected metadata patch object"))?
    {
        require(k != "authorId", "authorId is immutable")?;
        if v.is_null() {
            map.remove(k);
        } else {
            map.insert(k.clone(), v.clone());
        }
    }
    validate(&meta)?;
    let mut edits = Edits::default();
    let old_keys = fields(&old).collect::<HashSet<_>>();
    let new_keys = fields(&meta).collect::<HashSet<_>>();
    for k in old_keys.difference(&new_keys) {
        edits.change(k.clone(), seq, false)
    }
    for k in new_keys.difference(&old_keys) {
        edits.change(k.clone(), seq, true)
    }
    let batches = tx.open_table(BATCHES)?;
    let (last, batch) = batches.range(seq..)?.next().context("missing batch")??;
    let (max, first) = batch.value();
    // A missing batch can make this range return the following batch.
    // Check both deltas before patch_meta computes the posting offsets.
    ensure!(
        first > 0
            && first <= seq
            && last.value() - first < 100
            && max.checked_sub(row.at).is_some_and(|age| age >= 0),
        "invalid content batch"
    );
    search::patch_meta(tx, (max, first), seq, row.at, &old, &meta)?;
    edits.flush(tx)?;
    m.seq += 1;
    table.insert(seq, (m.seq, serde_json::to_vec(&meta)?.as_slice()))?;
    tx.open_table(CHANGES)?
        .insert(m.seq, (row.session.as_u128(), 0, 0))?;
    detail(
        tx,
        m.seq,
        json!({"kind":"metadata","entity_id":id,"metadata_revision":m.seq}),
    )?;
    Ok(json!({"id":id,"meta":meta,"metadata_revision":m.seq,"cursor":m.seq}))
}
pub(crate) fn update(
    tx: &WriteTransaction,
    m: &mut Manifest,
    id: Uuid,
    p: Update,
) -> Result<Value> {
    let mut s = load_session(tx, id)?;
    if p.expected_revision != s.revision {
        return Err(Fault::Conflict("session revision changed").into());
    }
    require(
        p.owner_id.is_some() || p.state.is_some() || p.org_id.is_some(),
        "empty session update",
    )?;
    if let Some(ref owner) = p.owner_id {
        identity(owner)?;
    }
    if let Some(org) = &p.org_id {
        identity(org)?;
    }
    remove_activity(tx, &s)?;
    if let Some(org) = p.org_id {
        s.org_id = Some(org);
    }
    if let Some(owner) = p.owner_id {
        s.owner_id = Some(owner)
    }
    if let Some(state) = p.state {
        s.state = state
    }
    let prev = s.revision;
    s.updated = now();
    s.edited = true;
    m.seq += 1;
    publish_session(tx, m, &mut s, 0)?;
    detail(
        tx,
        m.seq,
        json!({"kind":"session_updated","previous_revision":prev,"revision":s.revision}),
    )?;
    Ok(s.summary())
}

#[test]
fn corrupt_inline_batches_fail_verification_and_patch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let db = Engine::open(root.path())?;
    let session = db.write(Write::Start(Start {
        title: "batch coverage".into(),
        ..Default::default()
    }))?;
    let sid = serde_json::from_value(session["id"].clone())?;
    let a = Uuid::new_v4();
    for (head, id) in [(None, a), (Some(a), Uuid::new_v4())] {
        db.write(Write::Append(
            sid,
            serde_json::from_value(json!({
                "expectedHead":head,"entities":[{"id":id,"kind":"message","body":"text"}]
            }))?,
        ))?;
    }
    let seq = db.revision()? - 1;
    assert_eq!(db.verify()?, 2);
    let tx = db.db.begin_write()?;
    tx.open_table(BATCHES)?.insert(seq, (i64::MAX, seq))?;
    tx.commit()?;
    assert!(db.verify().is_err());
    let tx = db.db.begin_write()?;
    tx.open_table(BATCHES)?.remove(seq)?;
    tx.commit()?;
    assert!(db.verify().is_err());
    let error = db
        .write(Write::Patch(
            a,
            Patch {
                expected_revision: 0,
                meta: json!({"status":"reviewed"}),
            },
        ))
        .unwrap_err();
    assert!(error.to_string().contains("invalid content batch"));
    assert_eq!(db.entity(a)?["meta"], json!({}));
    Ok(())
}
