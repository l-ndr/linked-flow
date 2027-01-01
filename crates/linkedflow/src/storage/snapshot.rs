//! Offline local -> local/cloud handoff. A snapshot contains a closed
//! catalog and its segments. The store lock spans the whole copy.
//! No paths from the input are ever used during restore.

use crate::{
    engine::Engine,
    storage::log::sync_dir,
    storage::{log, private_dir, private_file},
};
use anyhow::{Context, Result, ensure};
use std::{
    fs::{self, File},
    io::{self, Read, Write as _},
    path::Path,
};
use tempfile::{NamedTempFile, TempDir};
use uuid::Uuid;

const MAGIC: &[u8; 8] = b"LFPACK01";

fn segment_name(store: Uuid, id: u64) -> String {
    format!("{}-{id:016x}.lfs", store.simple())
}

pub(super) fn parent(path: &Path) -> &Path {
    path.parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
}
fn number(input: &mut impl Read) -> Result<u64> {
    let mut bytes = [0; 8];
    input.read_exact(&mut bytes)?;
    Ok(u64::from_le_bytes(bytes))
}
fn store_file(out: &mut impl io::Write, path: &Path) -> Result<()> {
    let mut file = private_file().read(true).open(path)?;
    let n = file.metadata()?.len();
    out.write_all(&n.to_le_bytes())?;
    ensure!(io::copy(&mut file, out)? == n, "file changed during backup");
    Ok(())
}
fn restore_file(input: &mut impl Read, path: &Path, n: u64, remaining: &mut u64) -> Result<()> {
    *remaining = remaining
        .checked_sub(n)
        .context("restore byte limit exceeded")?;
    let mut f = private_file().write(true).create_new(true).open(path)?;
    ensure!(
        io::copy(&mut input.take(n), &mut f)? == n,
        "truncated backup"
    );
    f.sync_all()?;
    Ok(())
}

// The destination can appear while the staging directory is being verified.
// On platforms with exclusive rename, make the check part of publication.
fn publish_restore(from: &Path, to: &Path) -> Result<()> {
    #[cfg(any(target_os = "linux", target_os = "android", target_vendor = "apple"))]
    {
        use rustix::fs::{CWD, RenameFlags, renameat_with};
        renameat_with(CWD, from, CWD, to, RenameFlags::NOREPLACE)?;
    }
    #[cfg(not(any(target_os = "linux", target_os = "android", target_vendor = "apple")))]
    {
        ensure!(!to.try_exists()?, "destination already exists");
        fs::rename(from, to)?;
    }
    Ok(())
}

pub(super) fn stage(dest: &Path) -> Result<TempDir> {
    ensure!(!dest.try_exists()?, "destination already exists");
    let tmp = TempDir::new_in(parent(dest))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(tmp.path(), fs::Permissions::from_mode(0o700))?;
    }
    private_dir(&tmp.path().join("segments"))?;
    Ok(tmp)
}

// Conversion and verification operate on the private staging directory.
// An existing destination must never be replaced, even if it appeared
// while the copy was being verified.
pub(super) fn finish(tmp: TempDir, dest: &Path, store: Uuid, n: u64) -> Result<()> {
    Engine::upgrade_catalog(tmp.path(), Some(store))?;
    let dir = tmp.path().join("segments");
    // Normal crash recovery truncates uncommitted bytes on open. A closed
    // snapshot must already have exactly the committed length.
    let active = fs::symlink_metadata(dir.join(segment_name(store, n)))?;
    let db = Engine::open_existing_pinned(tmp.path(), store)?;
    verify_copy(&db, n, active)?;
    drop(db);
    sync_dir(&dir)?;
    sync_dir(tmp.path())?;
    publish_restore(tmp.path(), dest)?;
    let _ = tmp.keep();
    sync_dir(parent(dest))?;
    Ok(())
}

// The pack checksum covers the bytes as copied, including any prior damage.
fn verify_copy(db: &Engine, n: u64, active: fs::Metadata) -> Result<()> {
    {
        let w = db.writer.lock();
        ensure!(w.m.segment == n, "catalog mismatch");
        ensure!(
            active.is_file() && active.len() == w.m.tail,
            "active segment length differs from catalog"
        );
    }
    db.check_local_segments()
        .context("could not verify sealed segment lengths")?;
    db.verify()?;
    Ok(())
}

impl Engine {
    /// Verify the local store before writing a new snapshot. Consumes the
    /// exclusive handle and retains the store lock through publication.
    pub fn backup(mut self, dest: impl AsRef<Path>) -> Result<()> {
        let dest = dest.as_ref();
        let w = self.writer.get_mut();
        ensure!(!w.failed, "reopen store before backup");
        ensure!(
            w.m.archived == 0,
            "backup requires all segments on local disk"
        );
        ensure!(!dest.try_exists()?, "backup already exists");
        let (store, n) = (w.m.store, w.m.segment);
        verify_copy(&self, n, fs::symlink_metadata(self.log.path(n))?)?;
        let catalog = self.catalog_path()?;
        drop(self.db);
        let mut tmp = NamedTempFile::new_in(parent(dest))?;
        let mut out = zstd::stream::write::Encoder::new(tmp.as_file_mut(), 1)?;
        out.include_checksum(true)?;
        out.write_all(MAGIC)?;
        out.write_all(store.as_bytes())?;
        out.write_all(&n.to_le_bytes())?;
        store_file(&mut out, &catalog)?;
        for segment in 1..=n {
            store_file(&mut out, &self.log.path(segment))?;
        }
        out.finish()?.sync_all()?;
        tmp.persist_noclobber(dest)?;
        sync_dir(parent(dest))?;
        Ok(())
    }

    /// For trusted backups only. The Zstd checksum detects transmission
    /// errors. Verify source authenticity separately before opening.
    pub fn restore(src: impl AsRef<Path>, dest: impl AsRef<Path>) -> Result<()> {
        Self::restore_with_limits(src, dest, u64::MAX, u64::MAX)
    }

    /// Restore a trusted snapshot with limits on the sum of unpacked file
    /// lengths and the number of segment files. Budget extra space for the
    /// filesystem and for verification.
    pub fn restore_with_limits(
        src: impl AsRef<Path>,
        dest: impl AsRef<Path>,
        max_bytes: u64,
        max_segments: u64,
    ) -> Result<()> {
        let dest = &std::path::absolute(dest)?;
        let tmp = stage(dest)?;
        let mut input = zstd::stream::read::Decoder::new(File::open(src)?)?;
        input.window_log_max(26)?;
        let mut magic = [0; 8];
        input.read_exact(&mut magic)?;
        ensure!(&magic == MAGIC, "invalid backup");
        let mut uuid = [0; 16];
        input.read_exact(&mut uuid)?;
        let store = Uuid::from_bytes(uuid);
        let n = number(&mut input)?;
        ensure!(n > 0 && n < u64::MAX, "invalid segment count");
        ensure!(n <= max_segments, "restore segment limit exceeded");
        let mut remaining = max_bytes;
        let dir = tmp.path().join("segments");
        let catalog = number(&mut input)?;
        ensure!(catalog > 0, "empty catalog");
        restore_file(
            &mut input,
            &tmp.path().join("index.redb"),
            catalog,
            &mut remaining,
        )?;
        for id in 1..=n {
            let len = number(&mut input)?;
            ensure!(
                len <= log::MAX_SEALED && (id == n || len > 0),
                "invalid segment length"
            );
            restore_file(
                &mut input,
                &dir.join(segment_name(store, id)),
                len,
                &mut remaining,
            )?;
        }
        ensure!(input.read(&mut [0])? == 0, "unexpected data after backup");
        finish(tmp, dest, store, n)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Options, Start, Write};
    use serde_json::json;

    fn rotated_store(path: &Path) -> Result<Engine> {
        let db = Engine::with_options(
            path,
            Options {
                segment_bytes: 4096,
                ..Default::default()
            },
        )?;
        let session = db.write(Write::Start(Start {
            title: "test".into(),
            ..Default::default()
        }))?;
        let text = (0..256u32)
            .map(|i| format!("{} ", blake3::hash(&i.to_le_bytes())))
            .collect::<String>();
        db.write(Write::Append(
            serde_json::from_value(session["id"].clone())?,
            serde_json::from_value(json!({
                "expectedHead":null,
                "entities":[{"id":Uuid::new_v4(),"kind":"message","body":text}]
            }))?,
        ))?;
        assert_eq!(db.writer.lock().m.segment, 2);
        Ok(db)
    }

    #[test]
    fn backup_rejects_same_length_corruption() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let db = rotated_store(tmp.path())?;
        let path = db.log.path(1);
        let mut bytes = fs::read(&path)?;
        *bytes.last_mut().unwrap() ^= 1;
        fs::write(path, bytes)?;
        let dest = tmp.path().join("backup");
        let err = db.backup(&dest).unwrap_err();
        assert!(err.to_string().contains("checksum"));
        assert!(!dest.exists());
        Ok(())
    }

    #[test]
    fn restore_rejects_surplus_bytes_in_sealed_and_active_segments() -> Result<()> {
        let root = tempfile::tempdir()?;
        let dest = root.path().join("dest");
        for id in [1, 2] {
            let tmp = stage(&dest)?;
            let db = rotated_store(tmp.path())?;
            let store = db.store_id();
            let path = db.log.path(id);
            drop(db);
            private_file().append(true).open(path)?.write_all(&[0])?;
            let err = finish(tmp, &dest, store, 2).unwrap_err();
            assert!(err.to_string().contains("length"));
            assert!(fs::read_dir(root.path())?.next().is_none());
        }
        Ok(())
    }

    #[test]
    fn invalid_segment_lengths_are_rejected_before_copying() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let dest = tmp.path().join("dest");
        let src = tmp.path().join("snapshot");
        for len in [0, log::MAX_SEALED + 1] {
            let mut data = MAGIC.to_vec();
            data.extend_from_slice(Uuid::nil().as_bytes());
            data.extend_from_slice(&2u64.to_le_bytes());
            data.extend_from_slice(&1u64.to_le_bytes());
            data.push(0); // one-byte catalog, never opened
            data.extend_from_slice(&len.to_le_bytes());
            fs::write(&src, zstd::bulk::compress(&data, 1)?)?;
            let error = Engine::restore(&src, &dest).unwrap_err();
            assert_eq!(error.to_string(), "invalid segment length");
            assert!(!dest.exists());
            assert_eq!(fs::read_dir(tmp.path())?.count(), 1);
        }
        Ok(())
    }

    #[test]
    fn publication_preserves_an_empty_directory_created_during_restore() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let stage = tmp.path().join("stage");
        let dest = tmp.path().join("dest");
        fs::create_dir(&stage)?;
        fs::create_dir(&dest)?;
        assert!(publish_restore(&stage, &dest).is_err());
        assert!(stage.is_dir() && dest.is_dir());
        Ok(())
    }
}
