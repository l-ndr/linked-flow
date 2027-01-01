//! Offline catalog conversion. Build replacement tables a row at a time in
//! one copy-on-write transaction. The manifest and every table switch together.
//! Transcript segments, vector pages, order trees and change cursors stay put.

use super::{
    CATALOG, EVENTS, FORMAT, ROOT, SESSIONS, TITLES, lock_store, pack, private_file, save_manifest,
    unpack,
};
use crate::{
    engine::{Engine, Options},
    model::{Location, Manifest, Record, Session, State},
    search::{PostingEncoder, indexing, postings},
    session::{metadata, preview},
};
use anyhow::{Context, Result, ensure};
use redb::{
    Database, ReadableTable, ReadableTableMetadata, TableDefinition as Def, TableHandle,
    WriteTransaction,
};
use std::path::Path;
use uuid::Uuid;

const COMPACT: Def<u64, ()> = Def::new("compact_runs");
const SOURCE: Def<u64, &[u8]> = Def::new("upgrade_source");

impl Engine {
    /// Upgrade a stopped catalog under its exclusive lock. Make an independent
    /// backup first. This does not require archive credentials or verify bodies.
    /// Returns the catalog format. Repeating a completed upgrade is harmless.
    pub fn upgrade_catalog(path: impl AsRef<Path>, expected: Option<Uuid>) -> Result<u8> {
        let root = path.as_ref();
        let path = root.join("index.redb");
        ensure!(path.is_file(), "missing catalog");
        let _lock = lock_store(root)?;
        let file = private_file().read(true).write(true).open(path)?;
        ensure!(super::writable_len(&file)? > 0, "empty catalog");
        let db = Database::builder()
            .set_cache_size(Options::default().cache_bytes)
            .create_with_backend(redb::backends::FileBackend::new(file))?;
        let tx = db.begin_write()?;
        let mut m = {
            let root = tx.open_table(ROOT)?;
            let row = root.get(0)?.context("missing manifest")?;
            manifest(row.value())?
        };
        ensure!(
            expected.is_none_or(|id| id == m.store),
            "store UUID mismatch"
        );
        if (2..=7).contains(&m.version) {
            convert_tables(&tx, &m)?;
        }
        indexing::check_catalog(&tx, &m)?;
        if m.version == CATALOG {
            tx.abort()?;
        } else {
            m.version = CATALOG;
            save_manifest(&tx, &m)?;
            tx.commit()?;
        }
        Ok(FORMAT)
    }
}

pub(crate) fn manifest(bytes: &[u8]) -> Result<Manifest> {
    ensure!(
        matches!(bytes.first().copied(), Some(1..=10 | CATALOG)),
        "unsupported catalog format"
    );
    // Tuple-key manifests use the low bit for pending work. Expand it
    // into the explicit flag expected by the manifest decoder.
    let mut buf;
    let bytes = if (2..=7).contains(&bytes[0]) {
        buf = bytes.to_vec();
        buf.push(bytes[0] & 1);
        &buf[..]
    } else {
        bytes
    };
    let (m, rest) = postcard::take_from_bytes(bytes).context("unsupported catalog manifest")?;
    ensure!(rest.is_empty(), "unexpected manifest fields");
    Ok(m)
}

fn convert_tables(tx: &WriteTransaction, m: &Manifest) -> Result<()> {
    let mut directory = false;
    let mut bodies = false;
    let mut tuples = 0;
    let mut compact = 0;
    for table in tx.list_tables()? {
        let name = table.name();
        directory |= name == postings::RUNS.name();
        bodies |= name == "postings";
        tuples += usize::from(name.starts_with("postings."));
        compact += usize::from(name.starts_with("compact."));
    }
    ensure!(bodies, "missing body postings");
    ensure!(m.version < 4 || directory, "missing posting directory");
    let mut runs = tx.open_table(postings::RUNS)?;
    let dense = tx.open_table(COMPACT)?;
    ensure!(
        (tuples + compact > 0) == (m.version >= 4),
        "invalid posting directory"
    );
    ensure!(
        (compact > 0) == (m.version >= 6),
        "invalid compact directory"
    );
    let mut prev = 0;
    let mut encoder = PostingEncoder::default();
    for row in runs.iter()? {
        let start = row?.0.value();
        ensure!(prev < start && start <= m.seq, "invalid posting run");
        let name = postings::name(start);
        convert_terms(tx, &name, &name, start, &mut encoder)?;
        prev = start;
        tuples = tuples.checked_sub(1).context("missing posting run")?;
    }
    ensure!(tuples == 0, "unlisted posting runs");
    for row in dense.iter()? {
        let start = row?.0.value();
        ensure!(prev < start && start <= m.seq, "invalid compact run");
        tx.rename_table(
            postings::Lexicon::new(&format!("compact.{start}")),
            postings::Lexicon::new(&postings::name(start)),
        )?;
        runs.insert(start, ())?;
        prev = start;
        compact = compact.checked_sub(1).context("missing compact run")?;
    }
    ensure!(compact == 0, "unlisted compact postings");
    tx.delete_table(dense)?;
    // The tuple prefix starts before the first event, including any
    // deferred batch which does not yet have a single posting.
    if m.seq > 0 && runs.get(1)?.is_none() {
        convert_terms(tx, "postings", &postings::name(1), 1, &mut encoder)?;
        runs.insert(1, ())?;
    } else {
        // A fully packed catalog already has compact.1 and an empty prefix.
        let prefix = tx.open_table(tuple_terms("postings"))?;
        ensure!(prefix.is_empty()?, "overlapping posting runs");
        tx.delete_table(prefix)?;
    }
    for def in [TITLES, metadata::META_TERMS] {
        convert_terms(tx, def.name(), def.name(), 0, &mut encoder)?;
    }
    tx.open_table(indexing::QUEUE)?;
    convert_events(tx)
}

fn tuple_terms(name: &str) -> Def<'_, (&'static str, i64, u64), &'static [u8]> {
    Def::new(name)
}

fn convert_terms(
    tx: &WriteTransaction,
    source: &str,
    target: &str,
    start: u64,
    encoder: &mut PostingEncoder,
) -> Result<()> {
    let tmp = tuple_terms(SOURCE.name());
    tx.rename_table(tuple_terms(source), tmp)?;
    let old = tx.open_table(tmp)?;
    let mut out = postings::Writer::open(tx, Def::new(target), start)?;
    for row in old.iter()? {
        let (key, value) = row?;
        let (term, at, first) = key.value();
        ensure!(first >= start, "invalid posting sequence");
        out.insert(term, at, first, encoder.convert(value.value())?)?;
    }
    tx.delete_table(old)?;
    Ok(())
}

type InlinePreviewRecord<'a> = (
    Uuid,
    Uuid,
    Option<Uuid>,
    u64,
    &'a str,
    State,
    i64,
    &'a str,
    [u8; 32],
    Location,
    bool,
);

fn convert_events(tx: &WriteTransaction) -> Result<()> {
    tx.rename_table(EVENTS, SOURCE)?;
    let old = tx.open_table(SOURCE)?;
    // A fork can still show a snippet that has already fallen out of
    // its parent's recent window. Resolve each session against the source.
    let mut cache = tx.open_table(preview::RECENT)?;
    for session in tx.open_table(SESSIONS)?.iter()? {
        let (id, data) = session?;
        let session: Session = unpack(data.value())?;
        let mut entries: Vec<(u64, String)> = cache
            .get(id.value())?
            .map(|v| unpack(v.value()))
            .transpose()?
            .unwrap_or_default();
        let before = entries.len();
        for seq in session.latest {
            if preview::lookup(&entries, seq).is_none() {
                let data = old.get(seq)?.context("missing recent event")?;
                let entry: InlinePreviewRecord<'_> = postcard::from_bytes(data.value())?;
                if !entry.7.is_empty() {
                    entries.push((seq, entry.7.to_owned()));
                }
            }
        }
        if entries.len() != before {
            cache.insert(id.value(), pack(&entries)?.as_slice())?;
        }
    }
    let mut events = tx.open_table(EVENTS)?;
    for row in old.iter()? {
        let (key, value) = row?;
        // The inline preview slot precedes the fingerprint. The
        // per-session preview cache is independent and remains intact.
        let (id, session, parent, depth, kind, state, at, _preview, hash, loc, vector):
            InlinePreviewRecord<'_>
            = postcard::from_bytes(value.value())?;
        let record = Record {
            id,
            session,
            parent,
            depth,
            kind,
            state,
            at,
            hash,
            loc,
            vector,
        };
        events.insert(key.value(), pack(&record)?.as_slice())?;
    }
    tx.delete_table(old)?;
    Ok(())
}

// Construct the on-disk schemas directly so the compatibility tests need
// neither binary fixtures nor a second checkout of the engine.
#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        model::{Search, Start, Write},
        read,
    };
    use redb::ReadableDatabase;
    use serde_json::json;

    // A single-event batch has zero age in both encodings.
    fn tuple(
        tx: &WriteTransaction,
        table: postings::Lexicon<'_>,
        target: &str,
        word: &str,
        at: i64,
        first: u64,
    ) -> Result<()> {
        let old = tx.open_table(table)?;
        let bytes = old.first()?.context("missing term")?.1.value().to_vec();
        tx.delete_table(old)?;
        tx.open_table(tuple_terms(target))?
            .insert((word, at, first), bytes.as_slice())?;
        Ok(())
    }

    #[test]
    fn tuple_runs_and_pending_batches_survive_conversion() -> Result<()> {
        for version in 2..=7 {
            let root = tempfile::tempdir()?;
            let db = Engine::open(root.path())?;
            let store = db.store_id();
            let started = db.write(Write::Start(Start {
                title: "test".into(),
                ..Default::default()
            }))?;
            let sid = serde_json::from_value(started["id"].clone())?;
            let created = read::session(&db.db.begin_read()?, sid)?.updated;
            let event = Uuid::new_v4();
            let cmd = Write::Append(
                sid,
                serde_json::from_value(json!({
                    "expectedHead":null,"entities":[{"id":event,"kind":"user","body":"body","meta":{"tag":"blue"}}]
                }))?,
            );
            let pending = version & 1 == 1;
            if pending {
                db.write_group_deferred(vec![cmd])?.pop().unwrap()?;
            } else {
                db.write(cmd)?;
            }
            let row = read::record(&db.db.begin_read()?, 2)?;
            let mut bytes = pack(&read::manifest(&db.db.begin_read()?)?)?;
            assert_eq!(bytes.pop(), Some(u8::from(pending)));
            bytes[0] = version;
            let tx = db.db.begin_write()?;
            tx.open_table(ROOT)?.insert(0, bytes.as_slice())?;
            tuple(&tx, TITLES, "titles", "test", created, 1)?;
            tuple(
                &tx,
                metadata::META_TERMS,
                metadata::META_TERMS.name(),
                "blue",
                row.at,
                2,
            )?;
            if version >= 6 {
                let src = tx.open_table(postings::Lexicon::new("postings.2"))?;
                let mut out = postings::Writer::open(&tx, postings::Lexicon::new("compact.1"), 1)?;
                if let Some((_, value)) = src.first()? {
                    out.insert("body", row.at, 2, value.value())?;
                }
                tx.delete_table(src)?;
                tx.open_table(COMPACT)?.insert(1, ())?;
            } else {
                let name = if version < 4 {
                    "postings"
                } else {
                    "postings.2"
                };
                let body = postings::Lexicon::new("postings.2");
                if pending {
                    tx.delete_table(body)?;
                    tx.open_table(tuple_terms(name))?;
                } else {
                    tuple(&tx, body, name, "body", row.at, 2)?;
                }
            }
            tx.open_table(tuple_terms("postings"))?;
            if !matches!(version, 4 | 5) {
                tx.open_table(postings::RUNS)?.remove(2)?;
            }
            let original = pack(&(
                row.id,
                row.session,
                row.parent,
                row.depth,
                row.kind,
                row.state,
                row.at,
                "body",
                row.hash,
                row.loc,
                row.vector,
            ))?;
            tx.delete_table(preview::RECENT)?;
            // Failure in the final conversion must roll back the earlier index changes.
            tx.open_table(EVENTS)?.insert(2, &[][..])?;
            tx.commit()?;
            drop(db);
            assert!(Engine::open_existing(root.path()).is_err());
            assert!(Engine::upgrade_catalog(root.path(), Some(store)).is_err());
            let raw = Database::open(root.path().join("index.redb"))?;
            let tx = raw.begin_write()?;
            assert_eq!(tx.open_table(ROOT)?.get(0)?.unwrap().value(), bytes);
            tx.open_table(EVENTS)?.insert(2, original.as_slice())?;
            tx.commit()?;
            drop(raw);
            assert_eq!(Engine::upgrade_catalog(root.path(), Some(store))?, FORMAT);
            let db = Engine::open_existing_pinned(root.path(), store)?;
            assert_eq!(db.revision()?, 2);
            assert_eq!(db.session(sid)?["latest"][0]["preview"], "body");
            assert_eq!(
                db.stats()?["text_index"]["pending_batches"],
                u8::from(pending)
            );
            let result = db.search(&Search {
                q: "blue body".into(),
                ..Default::default()
            })?;
            assert_eq!(
                result["entities"][0]["id"],
                json!(event),
                "v{version} {result}"
            );
            assert_eq!(db.verify()?, 1);
        }
        Ok(())
    }
}
