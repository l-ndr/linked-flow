//! Each term has one logical entry per batch. The key
//! carries the highest timestamp and first sequence, independent of which
//! events contained the term. Other query terms can therefore probe the
//! exact same batch without looking at bodies or reading the whole corpus.

#[cfg(test)]
use crate::storage::{pack, save_manifest};
use crate::{
    engine::Engine,
    model::{Mode, Record, Search, Session, now, require},
    read,
    session::{metadata, order, preview},
    storage::{ACTIVITY, CREATED, EVENTS, SESSIONS, TITLES, unpack},
};
use anyhow::{Context, Result, ensure};
#[cfg(test)]
use redb::{Database, ReadableDatabase, TableDefinition as Def};
use redb::{ReadTransaction, ReadableTable, WriteTransaction};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    cmp::Reverse,
    collections::{BTreeMap, BTreeSet, BinaryHeap, HashMap},
};
use uuid::Uuid;

pub(crate) mod filter;
pub(crate) mod indexing;
pub(crate) mod postings;
pub(crate) mod vector;
pub use indexing::TextIndexStatus;
pub use vector::EmbeddingInput;

const WINDOW: usize = 1024;

// A hyphenated UUID is common in agent logs. Keeping it as one identifier
// avoids five random tree insertions and false matches on short fragments.
fn tokens(s: &str) -> impl Iterator<Item = &str> {
    s.split(|c: char| !c.is_alphanumeric() && c != '_' && c != '-')
        .flat_map(|s| {
            let sep = if s.len() == 36 && Uuid::try_parse(s).is_ok() {
                '\0'
            } else {
                '-'
            };
            s.split(sep)
        })
        .filter(|s| !s.is_empty() && s.len() <= 256)
}
fn words(s: &str) -> impl Iterator<Item = String> + '_ {
    tokens(s).map(str::to_lowercase)
}

// Repeated words only need a borrowed lookup key. Preserve str's full
// context-sensitive case conversion for non-ASCII text.
fn lookup_key<'a>(token: &'a str, scratch: &'a mut String) -> &'a str {
    if !token.is_ascii() {
        *scratch = token.to_lowercase();
    } else if token.as_bytes().iter().any(u8::is_ascii_uppercase) {
        scratch.clear();
        scratch.push_str(token);
        scratch.make_ascii_lowercase();
    } else {
        return token;
    }
    scratch
}
#[derive(Serialize, Deserialize, Default)]
struct Posting {
    doc: u8,
    age: u64,
    // First position absolute. Subsequent positions are unsigned deltas.
    pos: Vec<u32>,
    #[serde(skip)]
    last: u32,
}
#[derive(Default)]
pub(crate) struct Index {
    terms: HashMap<Box<str>, Vec<Posting>>,
    cursor: u32,
    scratch: String,
}
impl Index {
    fn text(&mut self, doc: u8, age: u64, s: &str) -> Result<()> {
        for token in tokens(s) {
            let term = lookup_key(token, &mut self.scratch);
            let docs = match self.terms.get_mut(term) {
                Some(docs) => docs,
                None => {
                    require(
                        self.terms.len() < 65536,
                        "too many distinct terms in one batch",
                    )?;
                    // Most distinct identifiers occur in just one document.
                    self.terms
                        .entry(Box::from(term))
                        .or_insert_with(|| Vec::with_capacity(1))
                }
            };
            if docs.last().map(|p| p.doc) != Some(doc) {
                docs.push(Posting {
                    doc,
                    age,
                    ..Posting::default()
                });
            }
            let p = docs.last_mut().unwrap();
            p.pos.push(self.cursor - p.last);
            p.last = self.cursor;
            self.cursor += 1;
        }
        self.cursor += 1; // no phrase can cross a field boundary
        Ok(())
    }
    fn visit(&mut self, doc: u8, age: u64, v: &Value) -> Result<()> {
        match v {
            Value::String(s) => self.text(doc, age, s)?,
            Value::Object(o) => {
                for x in o.values() {
                    self.visit(doc, age, x)?
                }
            }
            Value::Array(a) => {
                for x in a {
                    self.visit(doc, age, x)?
                }
            }
            _ => {}
        }
        Ok(())
    }
    pub fn title(&mut self, title: &str) -> Result<()> {
        self.text(0, 0, title)
    }
    pub fn body(&mut self, doc: u8, age: u64, v: &Value) -> Result<()> {
        self.cursor = 0;
        self.visit(doc, age, v)
    }
    pub fn meta(&mut self, doc: u8, age: u64, v: &Value) -> Result<()> {
        // Separate position space keeps phrases from crossing body/metadata.
        self.cursor = 1 << 30;
        self.visit(doc, age, v)
    }
    pub(crate) fn write(self, mut writer: postings::Writer<'_>, at: i64, first: u64) -> Result<()> {
        self.encode(|term, bytes| writer.insert(&term, at, first, bytes))
    }
    // Deferred indexing can sort and compress before taking the writer lock.
    // Keep a single contiguous buffer for all values in this batch.
    pub(crate) fn prepare(self) -> Result<PreparedIndex> {
        let mut terms = Vec::with_capacity(self.terms.len());
        let mut bytes = Vec::new();
        self.encode(|term, value| {
            bytes.extend_from_slice(value);
            terms.push((term, bytes.len()));
            Ok(())
        })?;
        Ok(PreparedIndex { terms, bytes })
    }
    fn encode(self, mut emit: impl FnMut(Box<str>, &[u8]) -> Result<()>) -> Result<()> {
        let mut encoder = PostingEncoder::default();
        // Hash while collecting repeated words, then walk the B+tree in key
        // order once per distinct term. Sorting moves only the owning handles.
        let mut terms = self.terms.into_iter().collect::<Vec<_>>();
        terms.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        for (term, mut docs) in terms {
            emit(term, encoder.encode(&mut docs)?)?;
        }
        Ok(())
    }
}

pub(crate) struct PreparedIndex {
    terms: Vec<(Box<str>, usize)>,
    bytes: Vec<u8>,
}
impl PreparedIndex {
    pub(crate) fn flush(
        self,
        mut writer: postings::Writer<'_>,
        max_time: i64,
        first: u64,
    ) -> Result<()> {
        let mut start = 0;
        for (term, end) in self.terms {
            writer.insert(&term, max_time, first, &self.bytes[start..end])?;
            start = end;
        }
        Ok(())
    }
}

// Scratch is shared by terms within one flush, then released. Small
// batches never need to allocate a zstd context.
#[derive(Default)]
pub(crate) struct PostingEncoder {
    raw: Vec<u8>,
    encoded: Vec<u8>,
    compressor: Option<zstd::bulk::Compressor<'static>>,
}
impl PostingEncoder {
    // Tuple-keyed trees store raw microsecond ages. Convert the list
    // directly, without tokenizing the original body or reading the log.
    pub(crate) fn convert(&mut self, bytes: &[u8]) -> Result<&[u8]> {
        self.encode(&mut unpack_list(bytes)?)
    }
    // Ages are stored in whole seconds where possible. The low bit tells them
    // from microseconds. Leaves the ages scaled, since no caller needs them.
    fn encode(&mut self, docs: &mut [Posting]) -> Result<&[u8]> {
        for doc in docs.iter_mut() {
            ensure!(doc.age <= i64::MAX as u64, "invalid posting age");
            doc.age = if doc.age.is_multiple_of(1_000_000) {
                (doc.age / 1_000_000) << 1
            } else {
                (doc.age << 1) | 1
            };
        }
        self.raw.clear();
        postcard::to_io(docs, &mut self.raw)?;
        if self.raw.len() >= 512 {
            let compressor = match &mut self.compressor {
                Some(c) => c,
                None => self.compressor.insert(zstd::bulk::Compressor::new(1)?),
            };
            // Prefix 0 cannot collide with a nonempty postcard list length.
            // Write the frame directly after it without a second allocation.
            self.encoded.clear();
            self.encoded
                .reserve(1 + zstd::zstd_safe::compress_bound(self.raw.len()));
            self.encoded.push(0);
            let mut frame = std::io::Cursor::new(&mut self.encoded);
            frame.set_position(1);
            compressor.compress_to_buffer(&self.raw, &mut frame)?;
            if self.encoded.len() < self.raw.len() {
                return Ok(&self.encoded);
            }
        }
        Ok(&self.raw)
    }
}

fn unpack_list(bytes: &[u8]) -> Result<Vec<Posting>> {
    if let Some(frame) = bytes.strip_prefix(&[0]) {
        // Bulk decompression reserves the entire supplied capacity, so use
        // the frame's own size and the limit only if it states none.
        const MAX_POSTING: u64 = 8 << 20;
        let size = zstd::zstd_safe::get_frame_content_size(frame)
            .map_err(|_| anyhow::anyhow!("invalid posting frame"))?
            .unwrap_or(MAX_POSTING);
        ensure!(size <= MAX_POSTING, "oversized posting frame");
        unpack(&zstd::bulk::decompress(frame, size as usize)?)
    } else {
        unpack(bytes)
    }
}
fn decode_list(bytes: &[u8]) -> Result<Vec<Posting>> {
    let mut docs = unpack_list(bytes)?;
    for doc in &mut docs {
        doc.age = if doc.age & 1 == 0 {
            (doc.age >> 1)
                .checked_mul(1_000_000)
                .context("invalid posting age")?
        } else {
            doc.age >> 1
        };
    }
    Ok(docs)
}

#[cfg(test)]
#[test]
fn indexing_and_queries_agree_on_words_and_positions() -> Result<()> {
    let text = "abc DEF-abc _tool ΟΣ İ 550E8400-E29B-41D4-A716-446655440000";
    let mut index = Index::default();
    index.body(0, 9, &json!([text, "ABC", "x".repeat(257)]))?;
    index.body(1, 0, &json!("ABC abc"))?;
    let keys: BTreeSet<&str> = index.terms.keys().map(AsRef::as_ref).collect();
    let expected: BTreeSet<_> = words(text).collect();
    assert_eq!(keys, expected.iter().map(String::as_str).collect());
    assert!(keys.contains("ος"));
    assert!(keys.contains("550e8400-e29b-41d4-a716-446655440000"));
    let docs = &index.terms["abc"];
    assert_eq!(docs.len(), 2);
    assert_eq!((docs[0].doc, docs[0].age), (0, 9));
    assert_eq!(docs[0].pos, [0, 2, 6]); // Includes the field boundary.
    assert_eq!(docs[1].pos, [0, 1]);
    Ok(())
}

#[cfg(test)]
#[test]
fn repeated_terms_remain_valid_at_the_batch_limit() -> Result<()> {
    let mut index = Index::default();
    for n in 0..65536 {
        index.title(&n.to_string())?;
    }
    index.title("0 1234 65535")?;
    assert!(index.title("65536").is_err());
    assert_eq!(index.terms.len(), 65536);
    Ok(())
}

#[cfg(test)]
#[test]
fn prepared_and_inline_postings_are_byte_identical() -> Result<()> {
    let db = Database::builder().create_with_backend(redb::backends::InMemoryBackend::new())?;
    let tx = db.begin_write()?;
    let batch = || -> Result<Index> {
        let mut index = Index::default();
        index.body(0, 50, &json!(["alpha", "echo ".repeat(1000), "zulu"]))?;
        index.body(1, 0, &json!("echo ALPHA"))?;
        Ok(index)
    };
    let inline: postings::Lexicon = Def::new("inline");
    let deferred: postings::Lexicon = Def::new("deferred");
    batch()?.write(postings::Writer::open(&tx, inline, 0)?, 99, 3)?;
    batch()?
        .prepare()?
        .flush(postings::Writer::open(&tx, deferred, 0)?, 99, 3)?;
    let inline = tx.open_table(inline)?;
    let deferred = tx.open_table(deferred)?;
    assert_eq!(inline.iter()?.count(), 3);
    assert_eq!(deferred.iter()?.count(), 3);
    for entry in inline.iter()? {
        let (key, value) = entry?;
        assert_eq!(deferred.get(key.value())?.unwrap().value(), value.value());
    }
    Ok(())
}

#[cfg(test)]
#[test]
fn reused_posting_buffers_match_independent_frames() -> Result<()> {
    let mut encoder = PostingEncoder::default();
    for count in [1, 506, 507, 4096, 2, 600, 8192, 1] {
        let mut docs = vec![Posting {
            pos: vec![1; count],
            ..Default::default()
        }];
        let raw = pack(&docs)?;
        let mut expected = raw.clone();
        if raw.len() >= 512 {
            let mut frame = vec![0];
            frame.extend(zstd::bulk::compress(&raw, 1)?);
            if frame.len() < raw.len() {
                expected = frame;
            }
        }
        let bytes = encoder.encode(&mut docs)?;
        assert_eq!(bytes, expected);
        assert_eq!(pack(&decode_list(bytes)?)?, raw);
    }
    Ok(())
}

#[cfg(test)]
#[test]
fn posting_frames_enforce_the_decode_limit() -> Result<()> {
    let raw = pack(&vec![Posting {
        pos: vec![1; 1024],
        ..Default::default()
    }])?;
    let mut encoded = vec![0];
    encoded.extend(zstd::bulk::compress(&raw, 1)?);
    assert_eq!(pack(&decode_list(&encoded)?)?, raw);
    encoded.truncate(1);
    encoded.extend(zstd::stream::encode_all(raw.as_slice(), 1)?);
    assert_eq!(pack(&decode_list(&encoded)?)?, raw);
    encoded.truncate(1);
    encoded.extend(zstd::bulk::compress(&vec![0; (8 << 20) + 1], 1)?);
    assert_eq!(
        decode_list(&encoded).err().unwrap().to_string(),
        "oversized posting frame"
    );
    Ok(())
}

pub(crate) fn patch_meta(
    tx: &WriteTransaction,
    (max, first): (i64, u64),
    seq: u64,
    at: i64,
    old: &Value,
    new: &Value,
) -> Result<()> {
    let mut prior = Index::default();
    let mut next = Index::default();
    let doc = u8::try_from(seq - first)?;
    prior.meta(doc, (max - at) as u64, old)?;
    next.meta(doc, (max - at) as u64, new)?;
    let mut table = postings::Writer::open(tx, metadata::META_TERMS, 0)?;
    let mut encoder = PostingEncoder::default();
    for term in prior
        .terms
        .keys()
        .chain(next.terms.keys())
        .collect::<std::collections::BTreeSet<_>>()
    {
        if let (Some(old), Some(new)) = (prior.terms.get(term), next.terms.get(term))
            && old[0].pos == new[0].pos
        {
            continue;
        }
        let mut list = table
            .get(term, max, first)?
            .map(|b| decode_list(b.value()))
            .transpose()?
            .unwrap_or_default();
        list.retain(|p| p.doc != doc);
        if let Some(docs) = next.terms.get(term) {
            let p = &docs[0];
            let i = list.partition_point(|p| p.doc < doc);
            list.insert(
                i,
                Posting {
                    doc,
                    age: p.age,
                    pos: p.pos.clone(),
                    last: 0,
                },
            );
        }
        if list.is_empty() {
            table.remove(term, max, first)?;
        } else {
            table.insert(term, max, first, encoder.encode(&mut list)?)?;
        }
    }
    Ok(())
}

fn merge_docs(list: &mut Vec<Posting>, extra: Vec<Posting>) {
    for mut p in extra {
        match list.binary_search_by_key(&p.doc, |x| x.doc) {
            Ok(i) => {
                let prior = &mut list[i];
                p.pos[0] -= prior.pos.iter().sum::<u32>();
                prior.pos.extend(p.pos);
            }
            Err(i) => list.insert(i, p),
        }
    }
}
struct Parsed {
    terms: Vec<String>,
    phrases: Vec<Vec<usize>>,
}
fn parse(q: &str) -> Result<Parsed> {
    require(q.len() <= 2048, "query too large")?;
    let mut terms = words(q).collect::<Vec<_>>();
    require(terms.len() <= 32, "maximum 32 query tokens")?;
    terms.sort_unstable_by(|a, b| (b.len(), b).cmp(&(a.len(), a)));
    terms.dedup();
    let mut phrases = Vec::new();
    for (i, part) in q.split('"').enumerate() {
        if i % 2 == 0 {
            continue;
        }
        let phrase = words(part)
            .map(|w| terms.iter().position(|x| *x == w).unwrap())
            .collect::<Vec<_>>();
        if phrase.len() > 1 {
            phrases.push(phrase)
        }
    }
    Ok(Parsed { terms, phrases })
}

impl Parsed {
    // Titles are short (at most 300 characters). Apply the same tokenizer
    // to a candidate from either the title index or the activity feed.
    fn matches_title(&self, title: &str) -> bool {
        if self.terms.len() == 1 && self.phrases.is_empty() {
            return words(title).any(|token| token == self.terms[0]);
        }
        let tokens = words(title).collect::<Vec<_>>();
        self.terms.iter().all(|term| tokens.contains(term))
            && self.phrases.iter().all(|phrase| {
                tokens.windows(phrase.len()).any(|part| {
                    part.iter()
                        .zip(phrase)
                        .all(|(word, &i)| word == &self.terms[i])
                })
            })
    }
}

// Title postings have immutable creation keys. Their order cannot bound
// current activity. Walk the selective posting list and, for broad queries,
// the activity feed in tandem. Stop when either source proves the top k.
// The set deduplicates sessions seen on both paths and holds at most k.
fn title_hits(
    tx: &ReadTransaction,
    query: &Parsed,
    before: i64,
    q: &Search,
    limit: usize,
) -> Result<BTreeSet<(i64, Reverse<Uuid>)>> {
    let mut hits = BTreeSet::new();
    let Some(mut anchor) = query.terms.first() else {
        return Ok(hits);
    };
    let titles = postings::Tree::open(tx, TITLES, 0, None)?;
    // Title frequency can be unrelated to body frequency. Check each
    // required word cheaply before walking either source of title hits.
    if query.terms.len() > 1 {
        let mut best = 8;
        for term in &query.terms {
            let word = term.as_str();
            let mut count = 0;
            for item in titles.batches(word)?.take(best) {
                item?;
                count += 1;
            }
            if count == 0 {
                return Ok(hits);
            }
            if count < best {
                best = count;
                anchor = term;
            }
        }
    }
    let created = tx.open_table(CREATED)?;
    let sessions = tx.open_table(SESSIONS)?;
    let feed;
    let activity;
    let mut recent: Box<dyn Iterator<Item = Result<(i64, u128)>> + '_> =
        if q.org_id.is_some() || q.owner_id.is_some() {
            let org = q.org_id.as_deref().unwrap_or("");
            let owner = q.owner_id.as_deref().unwrap_or("");
            feed = tx.open_table(metadata::FEED)?;
            Box::new(
                feed.range((org, owner, i64::MIN, 0)..(org, owner, before, 0))?
                    .rev()
                    .map(|item| {
                        let (_, _, updated, id) = item?.0.value();
                        Ok((updated, id))
                    }),
            )
        } else {
            activity = tx.open_table(ACTIVITY)?;
            Box::new(
                activity
                    .range(..(before, 0))?
                    .rev()
                    .map(|item| Ok(item?.0.value())),
            )
        };
    let word = anchor.as_str();
    let single_word = query.terms.len() == 1 && query.phrases.is_empty();
    'postings: for (i, posting) in titles.batches(word)?.enumerate() {
        let (_, seq, _) = posting?;
        // A unique term needs just one posting. Then favor the activity
        // feed, which avoids the creation-ID lookup and bounds broad hits.
        let probes = if i == 0 { 0 } else { 4 };
        for j in 0..=probes {
            let (sid, known_match) = if j == probes {
                (
                    created.get(seq)?.context("missing session id")?.value(),
                    single_word,
                )
            } else {
                let Some(entry) = recent.next() else {
                    break 'postings;
                };
                let (updated, id) = entry?;
                if hits.len() == limit && hits.first().is_some_and(|&(at, _)| at > updated) {
                    break 'postings;
                }
                if hits.contains(&(updated, Reverse(Uuid::from_u128(id)))) {
                    continue;
                }
                (id, false)
            };
            let s: Session = unpack(sessions.get(sid)?.context("missing session")?.value())?;
            if s.updated < before
                && (q.org_id.is_none() || q.org_id == s.org_id)
                && (q.owner_id.is_none() || q.owner_id == s.owner_id)
                && (known_match || query.matches_title(&s.title))
            {
                hits.insert((s.updated, Reverse(s.id)));
                if hits.len() > limit {
                    hits.pop_first();
                }
            }
        }
    }
    Ok(hits)
}

fn lexical(
    cache: &postings::View,
    tx: &ReadTransaction,
    query: &mut Parsed,
    before: i64,
    plan: &filter::Plan,
) -> Result<Vec<(i64, u64, u32)>> {
    let mut hits = BinaryHeap::<Reverse<(i64, u64, u32)>>::new();
    if query.terms.is_empty() {
        return Ok(vec![]);
    }
    let runs = postings::Runs::select(tx, plan.small.as_deref(), Some(cache))?;
    let meta = postings::Tree::open(tx, metadata::META_TERMS, 0, None)?;
    // Probe a bounded prefix of each conjunction term. A missing term
    // rules out the whole body/metadata intersection, and a rare term
    // makes a better anchor than a long, common identifier. Title hits
    // and semantic candidates remain independent of this intersection.
    let mut in_meta = Vec::with_capacity(query.terms.len());
    let mut best = (usize::MAX, 0);
    for (i, term) in query.terms.iter().enumerate() {
        let word = term.as_str();
        let mut extra = meta.batches(word)?.peekable();
        in_meta.push(extra.peek().is_some());
        if query.terms.len() > 1 {
            let mut n = 0;
            for item in extra.take(8) {
                item?;
                n += 1;
            }
            for table in runs.newest_first() {
                if n == 8 {
                    break;
                }
                for item in table.batches(word)?.take(8 - n) {
                    item?;
                    n += 1;
                }
            }
            if n == 0 {
                return Ok(vec![]);
            }
            best = best.min((n, i));
        } else {
            extra.next().transpose()?;
        }
    }
    let anchor = best.1;
    if anchor != 0 {
        query.terms.swap(0, anchor);
        in_meta.swap(0, anchor);
        for i in query.phrases.iter_mut().flatten() {
            if *i == 0 {
                *i = anchor;
            } else if *i == anchor {
                *i = 0;
            }
        }
    }
    let word = query.terms[0].as_str();
    let mut sources: Vec<(bool, postings::Batches)> = vec![];
    if let Some(ids) = &plan.small {
        // Sparse matches can jump straight to the batch of every candidate.
        let batches = tx.open_table(metadata::BATCHES)?;
        let mut keys = std::collections::BTreeSet::new();
        let mut end = 0;
        for &seq in ids {
            if seq > end {
                let (last, b) = batches
                    .range(seq..)?
                    .next()
                    .context("missing content batch")??;
                end = last.value();
                keys.insert(b.value());
            }
        }
        sources.push((
            false,
            Box::new(
                keys.into_iter()
                    .rev()
                    .map(|(at, first)| Ok((at, first, None))),
            ),
        ));
    } else {
        let bodies = runs.newest_first().map(|table| (false, table));
        for (from_meta, table) in bodies.chain(in_meta[0].then_some((true, &meta))) {
            sources.push((from_meta, table.batches(word)?));
        }
    }
    // Ingestion order can differ sharply from event time (e.g. importing
    // archived subagents last). Merge only one head per tree. Once the newest
    // remaining batch is too old, no other tree can improve the global heap.
    let mut newest = BinaryHeap::new();
    let mut heads = Vec::with_capacity(sources.len());
    for (i, (_, keys)) in sources.iter_mut().enumerate() {
        let head = keys.next().transpose()?;
        if let Some((time, first, _)) = &head {
            newest.push((*time, *first, i));
        }
        heads.push(head);
    }
    let mut scratch = Vec::new();
    let mut lists = Vec::with_capacity(query.terms.len());
    'batch: while let Some((max_time, first, i)) = newest.pop() {
        if hits.len() == WINDOW && max_time < hits.peek().unwrap().0.0 {
            break;
        }
        let (from_meta, keys) = &mut sources[i];
        let from_meta = *from_meta;
        let (_, _, anchor_bytes) = heads[i].take().unwrap();
        if let Some(next) = keys.next().transpose()? {
            newest.push((next.0, next.1, i));
            heads[i] = Some(next);
        }
        let table = runs.at(first)?;
        if from_meta && table.get((word, max_time, first), &mut scratch)?.is_some() {
            continue;
        }
        // A range hit already proves the anchor exists. Probe the other
        // terms first so a miss skips decoding its positions entirely.
        // Sparse lookups still start with the most selective term.
        lists.clear();
        let skip = usize::from(anchor_bytes.is_some());
        for idx in (skip..query.terms.len()).chain(0..skip) {
            let key = (query.terms[idx].as_str(), max_time, first);
            // A range scan already yielded the anchor postings. A sparse
            // lookup supplies only a key and must probe both indexes.
            let mut docs = if idx == 0
                && let Some(bytes) = &anchor_bytes
            {
                decode_list(bytes.value())?
            } else {
                table
                    .get(key, &mut scratch)?
                    .map(|v| decode_list(v.value()))
                    .transpose()?
                    .unwrap_or_default()
            };
            if in_meta[idx]
                && (!from_meta || idx != 0)
                && let Some(b) = meta.get(key, &mut scratch)?
            {
                merge_docs(&mut docs, decode_list(b.value())?)
            }
            if docs.is_empty() {
                continue 'batch;
            }
            lists.push(docs);
        }
        // Phrase offsets and the document intersection use anchor-first order.
        lists.rotate_right(skip);
        if !query.phrases.is_empty() {
            for doc in lists.iter_mut().flatten() {
                let mut pos = 0;
                for p in &mut doc.pos {
                    pos += *p;
                    *p = pos;
                }
            }
        }
        let mut positions = Vec::new();
        'doc: for hit in &lists[0] {
            let at = max_time
                .checked_sub(i64::try_from(hit.age)?)
                .context("invalid posting age")?;
            if at >= before {
                continue;
            }
            let seq = first
                .checked_add(u64::from(hit.doc))
                .context("invalid posting sequence")?;
            if !plan.allowed(seq) {
                continue;
            }
            let mut freq = hit.pos.len() as u32;
            positions.clear();
            if !query.phrases.is_empty() {
                positions.push(&hit.pos);
            }
            for docs in &lists[1..] {
                let Ok(i) = docs.binary_search_by_key(&hit.doc, |d| d.doc) else {
                    continue 'doc;
                };
                freq += docs[i].pos.len() as u32;
                if !query.phrases.is_empty() {
                    positions.push(&docs[i].pos);
                }
            }
            for phrase in &query.phrases {
                if !positions[phrase[0]].iter().any(|start| {
                    phrase.iter().enumerate().skip(1).all(|(offset, idx)| {
                        positions[*idx]
                            .binary_search(&(start + offset as u32))
                            .is_ok()
                    })
                }) {
                    continue 'doc;
                }
            }
            let candidate = Reverse((at, seq, freq));
            if hits.len() < WINDOW {
                hits.push(candidate);
            } else if candidate < *hits.peek().unwrap() {
                *hits.peek_mut().unwrap() = candidate;
            }
        }
    }
    Ok(hits.into_iter().map(|x| x.0).collect())
}

#[test]
fn phrase_window_keeps_newest_hits_across_timestamp_ties() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = Engine::open(dir.path())?;
    let tx = db.db.begin_write()?;
    let mut m = db.writer.lock().m.clone();
    m.seq = 2400;
    save_manifest(&tx, &m)?;
    let mut expected = Vec::new();
    // Every batch has the same maximum time. Later batches in scan order
    // must replace older hits without displacing newer ties.
    for first in (1..=2400).step_by(100) {
        let mut index = Index::default();
        for doc in 0..100u8 {
            let age = u64::from(doc % 3);
            index.body(doc, age, &json!("one two three"))?;
            expected.push((10 - age as i64, first + u64::from(doc), 3u32));
        }
        index.write(postings::append(&tx, first, 0, false)?, 10, first)?;
    }
    tx.commit()?;
    let mut q = parse("\"one two three\"")?;
    let mut hits = lexical(
        &postings::Cache::snapshot(&db.terms),
        &db.db.begin_read()?,
        &mut q,
        11,
        &filter::Plan::default(),
    )?;
    expected.sort_unstable();
    hits.sort_unstable();
    assert_eq!(hits, expected[expected.len() - WINDOW..]);
    Ok(())
}

fn bonus(now: i64, at: i64, life: f64) -> f64 {
    1. + 0.75 * (-(now.saturating_sub(at).max(0) as f64) / (86_400_000_000. * life)).exp2()
}
fn fuse(hits: &mut [(i64, u64, u32)], scores: &mut HashMap<u64, (i64, f64)>) {
    hits.sort_unstable_by_key(|h| Reverse(h.2));
    let mut previous = None;
    let mut rank = 0;
    for (i, &(at, seq, quality)) in hits.iter().enumerate() {
        if previous != Some(quality) {
            rank = i + 1;
            previous = Some(quality)
        }
        scores.entry(seq).or_insert((at, 0.)).1 += 1. / (60 + rank) as f64;
    }
}
#[derive(Clone, Copy)]
struct SessionHit {
    score: f64,
    at: i64,
    entity: Option<Uuid>,
}

impl Engine {
    /// Keyword and hybrid searches wait for all body terms in their snapshot.
    pub fn search(&self, q: &Search) -> Result<Value> {
        self.search_inner(q, false)
    }

    /// Search immediately. Deferred body terms can be missing. The response
    /// includes the text_index watermarks from the same snapshot as the hits.
    pub fn search_indexed(&self, q: &Search) -> Result<Value> {
        self.search_inner(q, true)
    }

    fn search_inner(&self, q: &Search, allow_lag: bool) -> Result<Value> {
        let limit = q.limit.unwrap_or(20);
        let life = q.half_life_days.unwrap_or(14.);
        let before = q.before.map(|t| t.timestamp_micros()).unwrap_or(i64::MAX);
        require(
            (1..=100).contains(&limit) && (0.01..=3650.).contains(&life),
            "invalid limit or half-life",
        )?;
        require(
            q.mode != Mode::Keyword || q.embedding.is_none(),
            "keyword mode cannot use a vector",
        )?;
        require(
            !matches!(q.mode, Mode::Semantic | Mode::Hybrid) || q.embedding.is_some(),
            "missing query embedding",
        )?;
        let mut parsed = parse(if q.mode == Mode::Semantic { "" } else { &q.q })?;
        require(
            q.mode != Mode::Hybrid || !parsed.terms.is_empty(),
            "hybrid mode needs query terms",
        )?;
        require(
            !parsed.terms.is_empty() || q.embedding.is_some(),
            "empty search",
        )?;
        let min_sim = q.min_similarity.unwrap_or(0.);
        require(
            (0.0..=1.0).contains(&min_sim),
            "similarity threshold outside 0..1",
        )?;
        // Reject malformed vector requests before walking a large scope or
        // decoding postings. Prepare the int8 query exactly once.
        let vector = if let Some(input) = &q.embedding {
            require(
                q.embedding_model
                    .as_ref()
                    .is_none_or(|name| *name == self.model),
                "embedding model mismatch",
            )?;
            require(
                q.vector_candidates.is_none_or(|n| (1..=32768).contains(&n)),
                "invalid vector candidate budget",
            )?;
            Some(vector::quantize(input)?)
        } else {
            None
        };
        let keys = filter::Plan::keys(q)?;
        let cache = postings::Cache::snapshot(&self.terms);
        let tx = self.search_snapshot(!allow_lag && !parsed.terms.is_empty())?;
        let plan = filter::Plan::new(&tx, q, &keys)?;
        let mut sims = HashMap::new();
        let mut scores = HashMap::new();
        fuse(
            &mut lexical(&cache, &tx, &mut parsed, before, &plan)?,
            &mut scores,
        );
        let mode = if let Some(vector) = vector.as_deref() {
            let mut hits = vector::nearest(
                &self.sketches,
                &tx,
                vector,
                before,
                q.vector_candidates,
                WINDOW,
                &plan,
            )?;
            hits.retain(|r| f32::from_bits(r.2) >= min_sim);
            sims.extend(hits.iter().map(|r| (r.1, f32::from_bits(r.2))));
            fuse(&mut hits, &mut scores);
            if parsed.terms.is_empty() {
                "semantic"
            } else {
                "hybrid"
            }
        } else {
            "keyword"
        };
        let clock = now();
        let mut ranked = scores
            .into_iter()
            .map(|(seq, (at, score))| (score * bonus(clock, at, life), at, seq))
            .collect::<Vec<_>>();
        ranked.sort_unstable_by(|a, b| b.partial_cmp(a).unwrap());
        let mut best = HashMap::<Uuid, SessionHit>::new();
        let mut entities = Vec::new();
        let mut positions = HashMap::<Uuid, BTreeMap<u64, usize>>::new();
        let mut previews = HashMap::new();
        let events = tx.open_table(EVENTS)?;
        // Several events can tie, and a single match can belong to many
        // forks. Finish the cutoff score/time before applying the UUID
        // tie-break. Retain only the best 'limit' distinct sessions.
        let mut current = None;
        let mut ties = BinaryHeap::new();
        for (score, at, seq) in ranked {
            if current != Some((score, at)) {
                if best.len() >= limit {
                    break;
                }
                current = Some((score, at));
                ties.clear();
            }
            let bytes = events.get(seq)?.context("dangling posting")?;
            // Once the entity page is full, only session winners matter.
            // Skip allocating the kind and preview strings for every loser.
            let row = if entities.len() < limit {
                Some(unpack::<Record>(bytes.value())?)
            } else {
                None
            };
            let (id, session) = match &row {
                Some(r) => (r.id, r.session),
                None => Record::identity(bytes.value())?,
            };
            let hit = SessionHit {
                score,
                at,
                entity: Some(id),
            };
            let mut add = |sid: Uuid, revision: u64, depth: u64| -> Result<()> {
                if (best.len() < limit || ties.peek().is_some_and(|&worst| sid < worst))
                    && let std::collections::hash_map::Entry::Vacant(slot) = best.entry(sid)
                {
                    slot.insert(hit);
                    ties.push(sid);
                    if best.len() > limit {
                        best.remove(&ties.pop().unwrap());
                    }
                }
                if let Some(row) = &row
                    && entities.len() < limit
                {
                    if let std::collections::hash_map::Entry::Vacant(slot) = previews.entry(sid) {
                        slot.insert(preview::read(&tx, sid)?);
                    }
                    let text = preview::lookup(&previews[&sid], seq);
                    let mut result = row.summary_at(sid, depth, text);
                    result["revision"] = json!(revision);
                    result["score"] = json!(score);
                    result["cosine"] = json!(sims.get(&seq));
                    entities.push(result);
                }
                Ok(())
            };
            if plan.scoped() {
                for (sid, revision, depth) in plan.occurrences(seq) {
                    add(sid, revision, depth)?;
                }
            } else if let Some(row) = &row {
                let session = read::session(&tx, row.session)?;
                add(row.session, session.revision, row.depth)?;
                if session.edited {
                    positions
                        .entry(row.session)
                        .or_default()
                        .insert(seq, entities.len() - 1);
                }
            } else {
                add(session, 0, 0)?;
            }
        }
        // One range walk per edited session for all returned hits. Scoped
        // queries already have positions from their range intersection.
        for (sid, hits) in positions {
            let s = read::session(&tx, sid)?;
            let mut offset = 0;
            s.tree.visit(
                &tx.open_table(order::NODES)?,
                0,
                s.depth,
                &mut |start, n| {
                    for (&seq, &i) in hits.range(start..start + n) {
                        entities[i]["depth"] = json!(offset + (seq - start) + 1);
                    }
                    offset += n;
                    Ok(())
                },
            )?;
        }
        if plan.titles() {
            for (updated, Reverse(id)) in title_hits(&tx, &parsed, before, q, limit)? {
                let score = bonus(clock, updated, life) / 60.;
                let hit = SessionHit {
                    score,
                    at: updated,
                    entity: None,
                };
                let slot = best.entry(id).or_insert(hit);
                if (score, updated) > (slot.score, slot.at) {
                    *slot = hit;
                }
            }
        }
        let sessions = tx.open_table(SESSIONS)?;
        let mut sorted = best.into_iter().collect::<Vec<_>>();
        // The activity boost rounds to the same float for very old hits.
        sorted.sort_unstable_by(|(aid, a), (bid, b)| {
            b.score
                .total_cmp(&a.score)
                .then_with(|| b.at.cmp(&a.at))
                .then_with(|| aid.cmp(bid))
        });
        let mut results = Vec::new();
        for (id, hit) in sorted.into_iter().take(limit) {
            let mut out = unpack::<Session>(
                sessions
                    .get(id.as_u128())?
                    .context("missing session")?
                    .value(),
            )?
            .summary();
            out["entity_id"] = json!(hit.entity);
            out["score"] = json!(hit.score);
            results.push(out);
        }
        // Move the completed pages into the response. Serializing them
        // through json! again clones every preview and field name.
        let mut out = json!({"embedding_model":self.model,"mode":mode});
        out["entities"] = Value::Array(entities);
        out["sessions"] = Value::Array(results);
        if allow_lag {
            out["text_index"] = json!(Self::snapshot_status(&tx)?);
        }
        Ok(out)
    }
}
