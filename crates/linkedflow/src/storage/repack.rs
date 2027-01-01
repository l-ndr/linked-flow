//! Repack local singleton frames in physical order into a new store.
//! Only event locations and the manifest change in the private catalog.
use super::{EVENTS, SESSIONS, log, pack, private_file, save_manifest, snapshot, unpack};
use crate::{
    engine::{Engine, Options, Writer},
    model::{Record, Session},
    session::{Pending, SHARED_FRAME},
};
use anyhow::{Context, Result, ensure};
use redb::{CompactionMode, Database, ReadableDatabase, ReadableTable};
use std::{
    fs::File,
    io::{self, Write as _},
    path::Path,
};
use uuid::Uuid;

impl Engine {
    /// Copy a stopped local store to a new directory, combining adjacent
    /// small frames when possible. Preserves the logical history and search
    /// indexes. The copy gets a new store UUID and its own archive namespace.
    pub fn repack(self, dest: impl AsRef<Path>) -> Result<()> {
        let dest = std::path::absolute(dest)?;
        let catalog = self.catalog_path()?;
        let root = catalog
            .parent()
            .context("missing store directory")?
            .canonicalize()?;
        ensure!(
            !snapshot::parent(&dest).canonicalize()?.starts_with(root),
            "choose a destination outside the source store"
        );
        let tmp = snapshot::stage(&dest)?;
        {
            let w = self.writer.lock();
            w.ready()?;
            ensure!(
                w.m.archived == 0,
                "repack requires all segments on local disk"
            );
            ensure!(
                w.file.metadata()?.len() == w.m.tail,
                "active segment length differs from catalog"
            );
        }
        self.check_local_segments()?;
        self.verify()?;
        // Keep the source directory lock through publication, but close
        // redb before copying its committed pages.
        drop(self.db);
        let mut input = private_file().read(true).open(catalog)?;
        let mut file = private_file()
            .read(true)
            .write(true)
            .create_new(true)
            .open(tmp.path().join("index.redb"))?;
        let len = input.metadata()?.len();
        ensure!(
            len > 0 && io::copy(&mut input, &mut file)? == len,
            "catalog changed during repack"
        );
        let mut db = Database::builder()
            .set_cache_size(Options::default().cache_bytes)
            .create_with_backend(redb::backends::FileBackend::new(file))?;
        let log = log::Log {
            dir: tmp.path().join("segments"),
            store: Uuid::new_v4(),
            cold: log::Cold::new(0),
            archive: None,
            archived: 0.into(),
        };
        let mut writer = self.writer.into_inner();
        writer.m.store = log.store;
        writer.m.segment = 1;
        writer.m.tail = 0;
        writer.file = log.recover(&writer.m)?;
        copy_frames(&self.log, &log, &db, &mut writer, self.segment_bytes)?;
        let segments = writer.m.segment;
        drop(writer);
        db.compact(CompactionMode::Maximum)?;
        drop(db);
        snapshot::finish(tmp, &dest, log.store, segments)
    }
}

// Bound modified catalog pages and output buffers independently. Close the
// read snapshot at each commit so redb can reuse the previous pages.
fn copy_frames(
    old: &log::Log,
    new: &log::Log,
    db: &Database,
    w: &mut Writer,
    target: u64,
) -> Result<()> {
    let mut file: Option<(u64, File)> = None;
    let mut next = 0;
    let mut current: Option<Session> = None;
    loop {
        let read = db.begin_read()?;
        let tx = db.begin_write()?;
        let mut pending = Pending {
            frames: Vec::new(),
            compressor: &mut w.compressor,
            bytes: 0,
            grouped: true,
            singles: Default::default(),
        };
        let mut offset = 0;
        let mut more = false;
        let sessions = read.open_table(SESSIONS)?;
        let mut events = None;
        for (i, item) in read.open_table(EVENTS)?.range(next..)?.enumerate() {
            let (key, value) = item?;
            let seq = key.value();
            let mut row: Record = unpack(value.value())?;
            let loc = row.loc;
            if loc.start == 0 {
                // Always finish one source frame. A single large event can
                // exceed these soft limits, but remains bounded by the codec.
                if i >= 4096
                    || pending.frames.len() >= 1 << 20
                    || w.m.tail + pending.frames.len() as u64 >= target
                {
                    more = true;
                    next = seq;
                    break;
                }
                if file.as_ref().is_none_or(|(n, _)| *n != loc.segment) {
                    file = Some((
                        loc.segment,
                        private_file().read(true).open(old.path(loc.segment))?,
                    ));
                }
                let (bytes, len) =
                    log::read_frame(&file.as_ref().context("missing source file")?.1, loc)?;
                if len == loc.len as usize && len <= SHARED_FRAME {
                    // Staging may flush its own batch into EVENTS.
                    events = None;
                    let session = match &current {
                        Some(s) if s.id == row.session => s,
                        _ => current.insert(unpack(
                            sessions
                                .get(row.session.as_u128())?
                                .context("missing session")?
                                .value(),
                        )?),
                    };
                    row.loc = pending.stage(&tx, &w.m, session, &log::decode(&bytes)?)?;
                    pending.singles.rows.push((seq, row));
                    continue;
                }
                // Preserve large or already shared frames byte for byte.
                pending.flush(&tx)?;
                offset = w.m.tail + pending.frames.len() as u64;
                pending.frames.extend_from_slice(&bytes);
            }
            row.loc.segment = w.m.segment;
            row.loc.offset = offset;
            if row.loc != loc {
                let table = match &mut events {
                    Some(t) => t,
                    None => events.insert(tx.open_table(EVENTS)?),
                };
                table.insert(seq, pack(&row)?.as_slice())?;
            }
        }
        drop(events);
        drop(sessions);
        drop(read);
        pending.flush(&tx)?;
        w.m.tail += pending.frames.len() as u64;
        ensure!(w.m.tail <= log::MAX_SEALED, "oversized repacked segment");
        w.file.write_all(&pending.frames)?;
        if w.m.tail >= target || !more {
            w.file.sync_all()?;
        }
        if w.m.tail >= target {
            w.file = new.rotate(&mut w.m)?;
        }
        save_manifest(&tx, &w.m)?;
        w.commit(tx)?;
        if !more {
            return Ok(());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Batch, DIM, Directory, Event, Insert, Patch, Search, Start, Write};
    use serde_json::json;
    use std::{fs, sync::Arc, time::Duration};

    fn start(db: &Engine, from: Option<Uuid>) -> Result<Uuid> {
        let s = db.write(Write::Start(Start {
            title: "Repack".into(),
            from,
            ..Default::default()
        }))?;
        Ok(serde_json::from_value(s["id"].clone())?)
    }

    fn event(body: &str) -> Event {
        serde_json::from_value(json!({"id":Uuid::new_v4(),"kind":"message","body":body})).unwrap()
    }

    fn append(s: Uuid, expected_head: Option<Uuid>, entities: Vec<Event>) -> Write {
        Write::Append(
            s,
            Batch {
                expected_head,
                entities,
                embedding_model: None,
            },
        )
    }

    #[test]
    fn repack_preserves_history_forks_metadata_and_deferred_work() -> Result<()> {
        let root = tempfile::tempdir()?;
        let src = root.path().join("source");
        let dest = root.path().join("packed");
        let db = Engine::open(&src)?;
        let original = db.store_id();
        let s = start(&db, None)?;
        let text = "We can compress the same words across message boundaries.";
        let mut a = event(text);
        a.embedding = Some(vec![1.0; DIM]);
        let b = event(text);
        let c = event(text);
        db.write(append(s, None, vec![a.clone()]))?;
        db.write(append(s, Some(a.id), vec![b.clone()]))?;
        let committed = fs::read(db.log.path(1))?;
        let fork = start(&db, Some(b.id))?;
        assert_eq!(fs::read(db.log.path(1))?, committed);
        let insert = Write::Insert(
            s,
            Box::new(Insert {
                operation_id: "late".into(),
                expected_revision: db.session(s)?["revision"].as_u64().unwrap(),
                after: a.id,
                before: b.id,
                after_depth: 1,
                entity: event("late arrival"),
                embedding_model: None,
            }),
        );
        db.write(insert.clone())?;
        let repaired = fs::read(db.log.path(1))?;
        assert!(repaired.starts_with(&committed));
        db.write(Write::Patch(
            a.id,
            Patch {
                expected_revision: 0,
                meta: json!({"status":"ready"}),
            },
        ))?;
        assert_eq!(fs::read(db.log.path(1))?, repaired);
        db.write_group_deferred(vec![append(s, Some(b.id), vec![c.clone()])])?
            .pop()
            .unwrap()?;
        let before = fs::read(db.log.path(1))?;
        let history = db.history(s, 0, 10)?;
        let branched = db.history(fork, 0, 10)?;
        let changes = db.changes(0, 100)?;
        db.repack(&dest)?;

        let packed = Engine::open_existing(&dest)?;
        assert_ne!(packed.store_id(), original);
        assert!(fs::metadata(packed.log.path(1))?.len() < before.len() as u64);
        assert_eq!(packed.history(s, 0, 10)?, history);
        assert_eq!(packed.history(fork, 0, 10)?, branched);
        assert_eq!(packed.changes(0, 100)?, changes);
        assert_eq!(packed.write(insert)?["replay"], true);
        assert_eq!(packed.index_pending()?, 1);
        let hits = packed.search(&Search {
            q: "\"words across\"".into(),
            embedding: a.embedding,
            ..Default::default()
        })?;
        assert_eq!(hits["entities"][0]["id"], json!(a.id));
        assert_eq!(hits["entities"].as_array().unwrap().len(), 3);
        packed.write(append(s, Some(c.id), vec![event("next")]))?;
        assert_eq!(packed.verify()?, 5);
        let old = Engine::open_existing_pinned(&src, original)?;
        assert_eq!(fs::read(old.log.path(1))?, before);
        assert_eq!(old.verify()?, 4);
        assert_eq!(old.text_index_status()?.pending_batches, 1);
        Ok(())
    }

    #[test]
    fn repack_keeps_shared_frames_and_rotates_at_frame_boundaries() -> Result<()> {
        let root = tempfile::tempdir()?;
        let src = root.path().join("source");
        let dest = root.path().join("packed");
        let db = Engine::with_options(
            &src,
            Options {
                archive: Some(Arc::new(Directory(root.path().join("archive")))),
                segment_bytes: 4096,
                ..Default::default()
            },
        )?;
        let s = start(&db, None)?;
        let text: String = (0..512)
            .map(|_| Uuid::new_v4().simple().to_string())
            .collect();
        let second = event("second");
        db.write(append(s, None, vec![event(&text), second.clone()]))?;
        db.write(append(s, Some(second.id), vec![event("third")]))?;
        let shared = fs::read(db.log.path(1))?;
        assert!(shared.len() > 4096);
        db.repack(&dest)?;
        let packed = Engine::open_existing_with_options(
            &dest,
            Options {
                archive: Some(Arc::new(Directory(root.path().join("archive")))),
                ..Default::default()
            },
        )?;
        assert_eq!(fs::read(packed.log.path(1))?, shared);
        assert_eq!(packed.verify()?, 3);
        assert!(packed.archive_one(Duration::ZERO)?);
        let invalid = root.path().join("invalid");
        assert!(packed.repack(&invalid).is_err());
        assert!(!invalid.exists());
        Ok(())
    }

    #[test]
    fn repack_commits_between_frames_even_when_a_frame_crosses_the_row_budget() -> Result<()> {
        let root = tempfile::tempdir()?;
        let dest = root.path().join("packed");
        let db = Engine::open(root.path().join("source"))?;
        let s = start(&db, None)?;
        let mut head = None;
        for count in [1, 1].into_iter().chain([100; 41]).chain([1, 1]) {
            let rows: Vec<_> = (0..count).map(|_| event("message")).collect();
            let last = rows.last().unwrap().id;
            db.write(append(s, head, rows))?;
            head = Some(last);
        }
        db.repack(&dest)?;
        let db = Engine::open_existing(&dest)?;
        assert_eq!(db.verify()?, 4104);
        assert_eq!(db.session(s)?["head"], json!(head));
        Ok(())
    }

    #[test]
    fn repack_refuses_existing_or_nested_destinations_and_damaged_input() -> Result<()> {
        let root = tempfile::tempdir()?;
        let src = root.path().join("source");
        let dest = root.path().join("existing");
        fs::create_dir(&dest)?;
        assert!(Engine::open(&src)?.repack(&dest).is_err());
        assert!(fs::read_dir(&dest)?.next().is_none());
        assert!(
            Engine::open_existing(&src)?
                .repack(src.join("nested"))
                .is_err()
        );
        let db = Engine::open_existing(&src)?;
        let s = start(&db, None)?;
        db.write(append(s, None, vec![event("damaged")]))?;
        let path = db.log.path(1);
        let mut bad = fs::read(&path)?;
        *bad.last_mut().unwrap() ^= 1;
        fs::write(&path, &bad)?;
        assert!(db.repack(root.path().join("failed")).is_err());
        assert_eq!(fs::read(path)?, bad);
        assert_eq!(fs::read_dir(root.path())?.count(), 2);
        Ok(())
    }
}
