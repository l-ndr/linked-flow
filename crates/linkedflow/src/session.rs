//! Changes to a session: creating or forking one, appending events and inserting a late one.
//! Its order, metadata and recent snippets are below it.

use crate::{
    model::{
        Batch, Event, Fault, Insert, Location, Manifest, Record, Session, Start, State, now,
        require, time,
    },
    search,
    search::{indexing, postings, vector},
    storage::{
        ACTIVITY, CHANGES, CREATED, EVENTS, FORKS, IDS, PENDING, SESSIONS, TITLES, WAITING, log,
        pack, unpack,
    },
};
use anyhow::{Context, Result};
use redb::{ReadableTable, WriteTransaction};
use serde_json::{Value, json};
use std::collections::HashSet;
use uuid::Uuid;

pub(crate) mod metadata;
pub(crate) mod order;
pub(crate) mod preview;

pub(crate) fn publish_session(
    tx: &WriteTransaction,
    m: &Manifest,
    s: &mut Session,
    first: u64,
) -> Result<()> {
    s.revision = m.seq;
    order::save(tx, s.id, m.seq, s.tree)?;
    metadata::feed(tx, s, true)?;
    tx.open_table(SESSIONS)?
        .insert(s.id.as_u128(), pack(s)?.as_slice())?;
    let key = (s.updated, s.id.as_u128());
    tx.open_table(ACTIVITY)?.insert(key, ())?;
    if s.state == State::Waiting {
        tx.open_table(WAITING)?.insert(key, ())?;
    }
    tx.open_table(CHANGES)?
        .insert(m.seq, (s.id.as_u128(), first, s.depth))?;
    Ok(())
}
pub(crate) fn load_session(tx: &WriteTransaction, id: Uuid) -> Result<Session> {
    unpack(
        tx.open_table(SESSIONS)?
            .get(id.as_u128())?
            .ok_or(Fault::Missing("session"))?
            .value(),
    )
}
pub(crate) fn refresh(tx: &WriteTransaction, s: &mut Session) -> Result<()> {
    s.depth = s.tree.len;
    s.latest = s.tree.page(
        &tx.open_table(order::NODES)?,
        s.depth.saturating_sub(preview::LIMIT as u64),
        s.depth,
    )?;
    s.latest.reverse();
    Ok(())
}
pub(crate) fn create(tx: &WriteTransaction, m: &mut Manifest, c: Start) -> Result<Value> {
    let title = c.title.trim().to_owned();
    require(
        !title.is_empty() && title.chars().count() <= 300,
        "invalid title",
    )?;
    let mut index = search::Index::default();
    index.title(&title)?;
    if let Some(ref org) = c.org_id {
        metadata::identity(org)?;
    }
    if let Some(ref owner) = c.owner_id {
        metadata::identity(owner)?;
    }
    require(
        c.from.is_some() || c.source.is_none(),
        "source requires from",
    )?;
    let mut s = Session {
        id: Uuid::new_v4(),
        title,
        base: c.from,
        origin: None,
        inherited: 0,
        depth: 0,
        head: c.from,
        state: State::Idle,
        updated: time(c.updated_at, now()),
        latest: vec![],
        org_id: c.org_id,
        owner_id: c.owner_id,
        revision: 0,
        tree: order::Tree::default(),
        edited: false,
    };
    if let Some(id) = c.from {
        let seq = tx
            .open_table(IDS)?
            .get(id.as_u128())?
            .ok_or(Fault::Missing("fork point"))?
            .value();
        let row: Record = unpack(
            tx.open_table(EVENTS)?
                .get(seq)?
                .context("missing event")?
                .value(),
        )?;
        let roots = tx.open_table(order::ROOTS)?;
        // The short form forks from the context in which the event was recorded.
        let (origin, tree, depth) = match c.source {
            Some(pos) => (
                pos.session_id,
                order::get(&roots, pos.session_id, pos.revision)?,
                pos.depth,
            ),
            None => {
                let sid = row.session.as_u128();
                let root = roots
                    .range((sid, seq)..=(sid, u64::MAX))?
                    .next()
                    .context("missing birth revision")??;
                (row.session, unpack(root.1.value())?, row.depth)
            }
        };
        let src = load_session(tx, origin)?;
        s.org_id = s.org_id.or(src.org_id);
        s.owner_id = s.owner_id.or(src.owner_id);
        require(
            depth > 0 && depth <= tree.len,
            "fork position outside revision",
        )?;
        if tree.page(&tx.open_table(order::NODES)?, depth - 1, depth)? != [seq] {
            return Err(Fault::Conflict("fork point mismatch").into());
        }
        s.origin = Some(origin);
        s.inherited = depth;
        s.tree = order::splice(tx, m.seq + 1, tree, depth, None)?;
        refresh(tx, &mut s)?;
        preview::update(tx, &s, origin, 0, &[], m.version)?;
        tx.open_table(FORKS)?
            .insert((id.as_u128(), m.seq + 1), s.id.as_u128())?;
    }
    m.seq += 1;
    index.write(postings::Writer::open(tx, TITLES, 0)?, s.updated, m.seq)?;
    tx.open_table(CREATED)?.insert(m.seq, s.id.as_u128())?;
    publish_session(tx, m, &mut s, 0)?;
    Ok(s.summary())
}
pub(crate) struct Gap {
    pub(crate) depth: u64,
    pub(crate) after: Uuid,
    pub(crate) before: Uuid,
}
pub(crate) struct Pending<'a> {
    pub(crate) frames: Vec<u8>,
    pub(crate) compressor: &'a mut zstd::bulk::Compressor<'static>,
    pub(crate) bytes: usize,
    pub(crate) grouped: bool,
    pub(crate) singles: Singles,
}

// Limit both random read amplification and verification lookahead.
pub(crate) const SHARED_FRAME: usize = 8 << 10;
#[derive(Default)]
pub(crate) struct Singles {
    data: Vec<u8>,
    pub(crate) rows: Vec<(u64, Record)>,
    scope: Option<(String, String)>,
}

impl Singles {
    fn fits(&self, session: &Session, bytes: usize) -> bool {
        // The store is the trust boundary. Only share across sessions
        // when both labels are present and agree at append time.
        if self.rows.len() == 100 || self.data.len() + bytes > SHARED_FRAME {
            return false;
        }
        match &self.scope {
            Some((org, owner)) => {
                session.org_id.as_ref() == Some(org) && session.owner_id.as_ref() == Some(owner)
            }
            None => self
                .rows
                .first()
                .is_none_or(|(_, r)| r.session == session.id),
        }
    }
}

impl Pending<'_> {
    // The caller queues the row with this location. Only flush writes the
    // catalog, once the final compressed size is known.
    pub(crate) fn stage(
        &mut self,
        tx: &WriteTransaction,
        m: &Manifest,
        s: &Session,
        data: &[u8],
    ) -> Result<Location> {
        if !self.singles.fits(s, data.len()) {
            self.flush(tx)?;
        }
        let group = &mut self.singles;
        if group.rows.is_empty() {
            group.scope = s
                .org_id
                .as_ref()
                .zip(s.owner_id.as_ref())
                .map(|(org, owner)| (org.clone(), owner.clone()));
        }
        let start = group.data.len() as u32;
        group.data.extend_from_slice(data);
        Ok(Location {
            segment: m.segment,
            offset: m.tail + self.frames.len() as u64,
            size: 0,
            start,
            len: data.len() as u32,
        })
    }

    pub(crate) fn flush(&mut self, tx: &WriteTransaction) -> Result<()> {
        let group = &mut self.singles;
        if !group.rows.is_empty() {
            let size = log::frame(&group.data, &mut self.frames, self.compressor)?;
            let mut events = tx.open_table(EVENTS)?;
            for (seq, mut row) in group.rows.drain(..) {
                row.loc.size = size;
                events.insert(seq, pack(&row)?.as_slice())?;
            }
            group.data.clear();
            group.scope = None;
        }
        Ok(())
    }
}

// A consumer can enable serde_json/preserve_order for the whole dependency
// graph. Keep the fingerprint identical to the default sorted-map encoding.
// These calls compile away for the default map.
fn canonicalize(event: &mut Event) {
    event.body.sort_all_objects();
    event.meta.sort_all_objects();
}

pub(crate) fn insert(
    tx: &WriteTransaction,
    m: &mut Manifest,
    id: Uuid,
    mut x: Insert,
    pending: &mut Pending<'_>,
) -> Result<Value> {
    metadata::identity(&x.operation_id)?;
    let mut ops = tx.open_table(metadata::OPERATIONS)?;
    let key = (id.as_u128(), x.operation_id.as_str());
    if let Some(entry) = ops.get(key)? {
        let (digest, reply): ([u8; 32], Vec<u8>) = unpack(entry.value())?;
        // Also recognize an exact replay saved with insertion-order keys.
        if blake3::hash(&serde_json::to_vec(&x)?).as_bytes() != &digest {
            canonicalize(&mut x.entity);
            if blake3::hash(&serde_json::to_vec(&x)?).as_bytes() != &digest {
                return Err(Fault::Conflict("operation ID reused").into());
            }
        }
        let mut out: Value = serde_json::from_slice(&reply)?;
        out["replay"] = json!(true);
        return Ok(out);
    }
    canonicalize(&mut x.entity);
    let hash = *blake3::hash(&serde_json::to_vec(&x)?).as_bytes();
    let s = load_session(tx, id)?;
    if x.expected_revision != s.revision || x.after_depth == 0 || x.after_depth >= s.depth {
        return Err(Fault::Conflict("revision or position changed").into());
    }
    let neighbors = s.tree.page(
        &tx.open_table(order::NODES)?,
        x.after_depth - 1,
        x.after_depth + 1,
    )?;
    let ids = tx.open_table(IDS)?;
    for (n, expected) in neighbors.into_iter().zip([x.after, x.before]) {
        if ids.get(expected.as_u128())?.map(|v| v.value()) != Some(n) {
            return Err(Fault::Conflict("neighbors changed").into());
        }
    }
    drop(ids);
    let batch = Batch {
        entities: vec![x.entity],
        expected_head: s.head,
        embedding_model: x.embedding_model,
    };
    let out = append(
        tx,
        m,
        id,
        batch,
        pending,
        Some(Gap {
            depth: x.after_depth,
            after: x.after,
            before: x.before,
        }),
        false,
    )?;
    ops.insert(key, pack(&(hash, serde_json::to_vec(&out)?))?.as_slice())?;
    Ok(out)
}
pub(crate) fn append(
    tx: &WriteTransaction,
    m: &mut Manifest,
    id: Uuid,
    mut b: Batch,
    pending: &mut Pending<'_>,
    gap: Option<Gap>,
    defer: bool,
) -> Result<Value> {
    require(
        (1..=100).contains(&b.entities.len()),
        "expected 1..100 entities",
    )?;
    let mut s = load_session(tx, id)?;
    require(
        b.embedding_model
            .as_ref()
            .is_none_or(|model| *model == m.model),
        "embedding model mismatch",
    )?;
    let mut ids = tx.open_table(IDS)?;
    let mut scratch = Vec::new();
    let mut fingerprint = |e: &Event| -> Result<[u8; 32]> {
        let mut digest = blake3::Hasher::new();
        // A repair must never satisfy a stale append retry.
        if gap.is_some() {
            digest.update(b"insert:");
        }
        // Hash one buffer rather than invoking the hasher for every
        // float and delimiter of a 384-coordinate input.
        scratch.clear();
        serde_json::to_writer(&mut scratch, e)?;
        digest.update(&scratch);
        Ok(*digest.finalize().as_bytes())
    };
    let mut parent = b.expected_head;
    if parent != s.head {
        pending.flush(tx)?;
        let events = tx.open_table(EVENTS)?;
        for e in &mut b.entities {
            let conflict = || Fault::Conflict("head changed");
            let seq = ids.get(e.id.as_u128())?.ok_or_else(conflict)?.value();
            let prev: Record = unpack(events.get(seq)?.context("broken id")?.value())?;
            if prev.parent != parent || prev.session != id {
                return Err(conflict().into());
            }
            if prev.hash != fingerprint(e)? {
                canonicalize(e);
                if prev.hash != fingerprint(e)? {
                    return Err(conflict().into());
                }
            }
            parent = Some(e.id);
        }
        return Ok(json!({"head":parent,"replay":true}));
    }
    let hashes = b
        .entities
        .iter_mut()
        .map(|event| {
            canonicalize(event);
            fingerprint(event)
        })
        .collect::<Result<Vec<_>>>()?;
    let mut index = search::Index::default();
    let mut meta_index = search::Index::default();
    let mut seen = HashSet::new();
    let mut data = scratch;
    data.clear();
    let mut lengths = Vec::with_capacity(b.entities.len());
    let mut times = Vec::new();
    let mut vectors = Vec::new();
    for e in &b.entities {
        if !seen.insert(e.id) || ids.get(e.id.as_u128())?.is_some() {
            return Err(Fault::Conflict("entity ID already used").into());
        }
        require(
            e.kind.len() <= 64
                && e.kind.starts_with(|c: char| c.is_ascii_lowercase())
                && e.kind
                    .bytes()
                    .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || b"_.-".contains(&c)),
            "invalid kind",
        )?;
        // The frame stores [body, {}]. Mutable fields live in the catalog.
        let start = data.len();
        data.push(b'[');
        serde_json::to_writer(&mut data, &e.body)?;
        require(
            !e.body.is_null() && data.len() - start - 1 <= 1_024_000,
            "invalid body",
        )?;
        metadata::validate(&e.meta)?;
        data.extend_from_slice(b",{}]");
        vectors.push(e.embedding.as_deref().map(vector::quantize).transpose()?);
        lengths.push(data.len() - start);
        times.push(time(e.added_at, now()));
    }
    let max_time = *times.iter().max().unwrap();
    let body_bytes = data.len();
    let defer = defer && indexing::eligible(tx, body_bytes)?;
    for (i, (e, at)) in b.entities.iter().zip(&times).enumerate() {
        if !defer {
            index.body(i as u8, (max_time - *at) as u64, &e.body)?;
        }
        meta_index.meta(i as u8, (max_time - *at) as u64, &e.meta)?;
    }
    // All user errors must occur before the first mutation in this request.
    // A group changes only physical framing. Logical batches retain
    // their own timestamps, queue descriptors and indexing positions.
    let share =
        pending.grouped && gap.is_none() && lengths.len() == 1 && body_bytes <= SHARED_FRAME;
    let mut events = None;
    let (single, batch);
    let locations = if share {
        single = pending.stage(tx, m, &s, &data)?;
        std::slice::from_ref(&single)
    } else {
        pending.flush(tx)?;
        events = Some(tx.open_table(EVENTS)?);
        batch = log::encode(&data, &lengths, m.segment, m.tail, pending)?;
        &batch
    };
    drop(data);
    let at = gap.as_ref().map_or(s.depth, |g| g.depth);
    let first = at + 1;
    let start = m.seq + 1;
    let count = b.entities.len() as u64;
    metadata::remove_activity(tx, &s)?;
    let mut edits = metadata::Edits::default();
    let mut meta_table = tx.open_table(metadata::META)?;
    tx.open_table(metadata::BATCHES)?
        .insert(m.seq + count, (max_time, start))?;
    meta_index.write(
        postings::Writer::open(tx, metadata::META_TERMS, 0)?,
        max_time,
        start,
    )?;
    let mut pending_vectors = tx.open_table(PENDING)?;
    let mut updates = Vec::new();
    let run = postings::append(tx, start, pending.bytes, m.pending_text)?;
    if defer {
        tx.open_table(indexing::QUEUE)?
            .insert(start, (m.seq + count, body_bytes as u32))?;
        m.pending_text = true;
    } else {
        index.write(run, max_time, start)?;
    }
    for (i, e) in b.entities.iter().enumerate() {
        m.seq += 1;
        let row = Record {
            id: e.id,
            session: id,
            parent: gap.as_ref().map(|g| g.after).or(s.head),
            depth: first + i as u64,
            kind: e.kind.clone(),
            state: e.state,
            at: times[i],
            hash: hashes[i],
            loc: locations[i],
            vector: vectors[i].is_some(),
        };
        ids.insert(e.id.as_u128(), m.seq)?;
        if let Some(events) = &mut events {
            events.insert(m.seq, pack(&row)?.as_slice())?;
        } else {
            pending.singles.rows.push((m.seq, row));
        }
        if e.meta != json!({}) {
            meta_table.insert(m.seq, (0, serde_json::to_vec(&e.meta)?.as_slice()))?;
            edits.add(m.seq, &e.meta);
        }
        if let Some(v) = vectors[i].take() {
            updates.push((times[i], m.seq, v));
        } else if gap.is_some() || matches!(e.kind.as_str(), "message" | "assistant" | "user") {
            pending_vectors.insert(m.seq, ())?;
        }
        if gap.is_none() {
            s.head = Some(e.id);
            s.state = e.state;
            s.latest.insert(0, m.seq);
            s.latest.truncate(preview::LIMIT);
        }
    }
    edits.flush(tx)?;
    vector::insert(tx, updates)?;
    s.tree = order::splice(tx, m.seq, s.tree, at, Some(order::Tree::run(start, count)))?;
    s.depth = s.tree.len;
    m.last_append = now();
    let previous = s.revision;
    if let Some(g) = &gap {
        s.edited = true;
        s.updated = m.last_append;
        refresh(tx, &mut s)?;
        metadata::detail(
            tx,
            m.seq,
            json!({"kind":"inserted","previous_revision":previous,"revision":m.seq,
            "entity_id":b.entities[0].id,"after":g.after,"before":g.before,"depth":first}),
        )?;
    } else {
        s.updated = s.updated.max(max_time);
    }
    if gap.is_none() || s.latest.contains(&start) {
        preview::update(tx, &s, id, start, &b.entities, m.version)?;
    }
    publish_session(tx, m, &mut s, first)?;
    Ok(json!({"head":s.head,"replay":false,"revision":s.revision,"depth":s.depth,"first":first}))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Engine, Patch, Write};
    use redb::ReadableDatabase;

    fn session(db: &Engine, org: Option<&str>, owner: Option<&str>) -> Result<Uuid> {
        let s = db.write(Write::Start(Start {
            title: "Test".into(),
            owner_id: owner.map(str::to_owned),
            org_id: org.map(str::to_owned),
            ..Default::default()
        }))?;
        Ok(serde_json::from_value(s["id"].clone())?)
    }

    fn single(session: Uuid, id: Uuid, parent: Option<Uuid>, text: &str) -> Write {
        Write::Append(
            session,
            serde_json::from_value(json!({
                "expectedHead":parent, "entities":[{"id":id, "kind":"message", "body":text}]
            }))
            .unwrap(),
        )
    }

    #[test]
    fn shared_frames_stop_at_scope_size_and_commit_boundaries() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let db = Engine::open(tmp.path())?;
        let mut commands = vec![];
        for (org, owner) in [
            (Some("a"), Some("x")),
            (Some("a"), Some("x")),
            (Some("a"), Some("y")),
            (Some("b"), Some("y")),
            (Some("b"), None),
            (Some("b"), None),
            (None, Some("x")),
            (None, Some("x")),
        ] {
            commands.push(single(
                session(&db, org, owner)?,
                Uuid::new_v4(),
                None,
                "repeat this transcript",
            ));
        }
        let s = session(&db, None, None)?;
        let [a, b, c, d] = std::array::from_fn(|_| Uuid::new_v4());
        let body = "z".repeat(SHARED_FRAME / 2 - 7);
        commands.extend([
            single(s, a, None, &body),
            single(s, b, Some(a), &body),
            single(s, c, Some(b), "tail"),
        ]);
        for result in db.write_group_deferred(commands)? {
            result?;
        }
        db.write(single(s, d, Some(c), "next"))?;
        let tx = db.db.begin_read()?;
        let mut frames = vec![];
        for row in tx.open_table(EVENTS)?.iter()? {
            frames.push(unpack::<Record>(row?.1.value())?.loc);
        }
        assert_eq!(frames[0].offset, frames[1].offset);
        assert_eq!(frames[8].offset, frames[9].offset);
        assert_eq!((frames[9].start + frames[9].len) as usize, SHARED_FRAME);
        for i in [2, 3, 4, 5, 6, 7, 8, 10, 11] {
            assert_ne!(frames[i - 1].offset, frames[i].offset);
        }
        // The first two bodies together use fewer bytes than two copies
        // of the same text written alone in the third frame location.
        assert!(frames[0].size < 2 * frames[2].size);
        drop(tx);
        drop(db);
        let db = Engine::open_existing(tmp.path())?;
        assert_eq!(db.verify()?, 12);
        assert_eq!(db.index_pending()?, 11);
        assert_eq!(db.entity(b)?["body"], body);
        assert_eq!(db.verify()?, 12);
        Ok(())
    }

    #[test]
    fn shared_frame_writes_are_visible_within_a_commit() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let db = Engine::open(tmp.path())?;
        let s = session(&db, None, None)?;
        let [a, b, c] = std::array::from_fn(|_| Uuid::new_v4());
        let first = single(s, a, None, "first");
        let results = db
            .write_group(vec![
                first.clone(),
                first,
                single(s, b, Some(a), "second"),
                Write::Patch(
                    b,
                    Patch {
                        expected_revision: 0,
                        meta: json!({"status":"received"}),
                    },
                ),
                single(s, c, Some(b), "third"),
                Write::Start(Start {
                    from: Some(c),
                    title: "fork".into(),
                    ..Default::default()
                }),
            ])?
            .into_iter()
            .collect::<Result<Vec<_>, _>>()?;
        assert_eq!(results[1]["replay"], true);
        assert_eq!(db.entity(b)?["meta"]["status"], "received");
        assert_eq!(results[5]["depth"], 3);
        assert_eq!(db.verify()?, 3);
        Ok(())
    }
}
