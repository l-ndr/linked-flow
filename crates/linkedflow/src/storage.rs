//! What lives on disk: the catalog's tables and manifest, private files, and the archive of
//! sealed segments. The files of event bodies, the commit queue and backups are below it.

use crate::{
    engine::Engine,
    model::{Manifest, Record, now},
    search::postings,
    storage::log::sync_dir,
};
use anyhow::{Context, Result, ensure};
use redb::{Database, ReadableDatabase, ReadableTable, TableDefinition as Def, WriteTransaction};
use serde::{Serialize, de::DeserializeOwned};
use std::{
    fs::{self, File},
    path::Path,
};

pub(crate) mod group;
pub(crate) mod log;
mod maintenance;
pub(crate) mod migrate;
mod repack;
mod snapshot;
pub use log::{Archive, Directory};

pub(crate) const ROOT: Def<u8, &[u8]> = Def::new("manifest");
pub(crate) const SESSIONS: Def<u128, &[u8]> = Def::new("sessions");
pub(crate) const IDS: Def<u128, u64> = Def::new("entity_ids");
pub(crate) const EVENTS: Def<u64, &[u8]> = Def::new("events");
pub(crate) const ACTIVITY: Def<(i64, u128), ()> = Def::new("activity");
pub(crate) const WAITING: Def<(i64, u128), ()> = Def::new("waiting");
pub(crate) const FORKS: Def<(u128, u64), u128> = Def::new("forks");
pub(crate) const CHANGES: Def<u64, (u128, u64, u64)> = Def::new("changes");
pub(crate) const PENDING: Def<u64, ()> = Def::new("needs_embedding");
pub(crate) const SKETCHES: Def<u64, &[u8]> = Def::new("binary_pages");
pub(crate) const VECTORS: Def<(i64, u64), &[u8]> = Def::new("vectors");
pub(crate) const TITLES: postings::Lexicon<'static> = Def::new("titles");
pub(crate) const CREATED: Def<u64, u128> = Def::new("created");

/// The layout of the catalog. Raise it with any change to what is stored.
pub(crate) const FORMAT: u8 = 1;
// Reserve the high bit for versioned catalogs. The same low bits also
// occur in untagged stores with different layouts. Validate the full byte
// before opening any tables, and strip the tag only for display.
const TAG: u8 = 0x80;
const _: () = assert!(FORMAT > 0 && FORMAT < TAG);
pub(crate) const CATALOG: u8 = TAG | FORMAT;

impl Manifest {
    pub(crate) fn format(&self) -> u8 {
        self.version & !TAG
    }

    pub(crate) fn supports_packing(&self) -> bool {
        matches!(self.version, 10 | CATALOG)
    }
}

pub(crate) fn pack<T: Serialize>(value: &T) -> Result<Vec<u8>> {
    Ok(postcard::to_stdvec(value)?)
}
pub(crate) fn unpack<T: DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    Ok(postcard::from_bytes(bytes)?)
}

pub(crate) fn private_file() -> fs::OpenOptions {
    #[allow(unused_mut)]
    let mut options = File::options();
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options
            .mode(0o600)
            .custom_flags(rustix::fs::OFlags::NOFOLLOW.bits() as i32);
    }
    options
}

// Recovery can truncate a segment or rewrite catalog pages. NOFOLLOW
// excludes symlinks, but a hard link would also change the other file.
pub(crate) fn writable_len(file: &File) -> Result<u64> {
    let info = file.metadata()?;
    ensure!(info.is_file(), "expected a regular store file");
    #[cfg(unix)]
    ensure!(
        std::os::unix::fs::MetadataExt::nlink(&info) == 1,
        "writable store files must not have hard links"
    );
    Ok(info.len())
}

pub(crate) fn lock_store(root: &Path) -> Result<File> {
    let lock = private_file()
        .create(true)
        .truncate(false)
        .write(true)
        .open(root.join("LOCK"))?;
    lock.try_lock().context("store already open")?;
    Ok(lock)
}

pub(crate) fn private_dir(path: &Path) -> Result<()> {
    let path = std::path::absolute(path)?;
    let mut d = fs::DirBuilder::new();
    #[cfg(unix)]
    let mut parents = Vec::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        d.mode(0o700);
        // Sync each parent containing a newly created directory entry.
        // Syncing the store itself only persists entries inside the store.
        for dir in path.ancestors() {
            if dir.try_exists()? {
                break;
            }
            parents.push(dir.parent().context("missing directory root")?);
        }
    }
    d.recursive(true).create(&path)?;
    #[cfg(unix)]
    for dir in parents {
        sync_dir(dir)?;
    }
    Ok(())
}

pub(crate) fn save_manifest(tx: &WriteTransaction, m: &Manifest) -> Result<()> {
    tx.open_table(ROOT)?.insert(0, pack(m)?.as_slice())?;
    Ok(())
}
pub(crate) fn publish(db: &Database, m: &Manifest) -> Result<()> {
    let tx = db.begin_write()?;
    save_manifest(&tx, m)?;
    tx.commit()?;
    Ok(())
}

impl Engine {
    fn catalog_path(&self) -> Result<std::path::PathBuf> {
        Ok(self
            .log
            .dir
            .parent()
            .context("catalog path")?
            .join("index.redb"))
    }

    /// Check the presence and lengths of sealed segments still on local disk.
    /// Run before serving traffic. This avoids reading bodies or calling the archive.
    /// Use [`Self::verify`] to check the contents, including archived frames.
    pub fn check_local_segments(&self) -> Result<()> {
        let _archive = self.archive_lock.lock();
        let sealed = {
            let w = self.writer.lock();
            w.ready()?;
            w.m.archived + 1..w.m.segment
        };
        for segment in sealed {
            let info = fs::symlink_metadata(self.log.path(segment))
                .with_context(|| format!("cannot inspect sealed segment {segment}"))?;
            ensure!(
                info.is_file() && info.len() == self.sealed_length(segment)?,
                "sealed segment {segment} length differs from catalog"
            );
        }
        Ok(())
    }

    /// Tier one sealed segment. No network I/O occurs under the writer lock.
    /// An interrupted upload leaves the authoritative local copy intact.
    pub fn archive_one(&self, age: std::time::Duration) -> Result<bool> {
        let archive = self.log.archive.as_ref().context("no archive configured")?;
        let _worker = self.archive_lock.lock();
        let segment = {
            let mut w = self.writer.lock();
            w.ready()?;
            if w.m.archived + 1 == w.m.segment
                && w.m.tail != 0
                && now().saturating_sub(w.m.last_append)
                    >= age.as_micros().min(i64::MAX as u128) as i64
            {
                w.failed = true;
                let mut m = w.m.clone();
                w.file = self.log.rotate(&mut m)?;
                publish(&self.db, &m)?;
                w.m = m;
                w.failed = false;
            }
            if w.m.archived + 1 >= w.m.segment {
                return Ok(false);
            }
            if w.m.pending_text && self.pending_text_segment()? <= w.m.archived + 1 {
                return Ok(false);
            }
            w.m.archived + 1
        };
        let path = self.log.path(segment);
        let file = private_file().read(true).open(&path)?;
        let info = file.metadata()?;
        ensure!(info.is_file(), "expected a regular segment file");
        if info.modified()?.elapsed().unwrap_or_default() < age {
            return Ok(false);
        }
        let expected = self.sealed_length(segment)?;
        let data = log::sealed_bytes(&file, expected)?;
        drop(file);
        if let Some(dir) = archive.directory_path() {
            log::check_archive_paths(&self.log.dir, dir)?;
        }
        archive.put(&self.log.name(segment), data)?;
        if let Some(dir) = archive.directory_path() {
            log::check_archive_paths(&self.log.dir, dir)?;
        }
        {
            let mut w = self.writer.lock();
            w.ready()?;
            w.failed = true;
            let mut m = w.m.clone();
            m.archived = segment;
            publish(&self.db, &m)?;
            w.m = m;
            self.log.mark_archived(segment);
            w.failed = false;
        }
        fs::remove_file(path)?;
        sync_dir(&self.log.dir)?;
        Ok(true)
    }

    // Event sequence follows physical append order even when a gap is
    // repaired. Seek the last frame in this segment without scanning the
    // catalog. Non-event commits leave gaps, so probe the preceding event.
    fn sealed_length(&self, segment: u64) -> Result<u64> {
        let tx = self.db.begin_read()?;
        let events = tx.open_table(EVENTS)?;
        let (last, bytes) = events.last()?.context("missing sealed events")?;
        let mut loc = unpack::<Record>(bytes.value())?.loc;
        if loc.segment > segment {
            let (mut lo, mut hi) = (0, last.value());
            while hi - lo > 1 {
                let mid = lo + (hi - lo) / 2;
                match events.range(..=mid)?.next_back().transpose()? {
                    Some((seq, row)) => {
                        let probe = unpack::<Record>(row.value())?.loc;
                        if probe.segment > segment {
                            hi = seq.value();
                        } else {
                            lo = mid;
                            loc = probe;
                        }
                    }
                    None => lo = mid,
                }
            }
        }
        ensure!(loc.segment == segment, "missing sealed segment in catalog");
        loc.offset
            .checked_add(u64::from(loc.size))
            .context("invalid segment length")
    }
}
