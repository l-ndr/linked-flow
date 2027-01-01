//! Each index entry points directly to one independently decodable Zstd frame.
//! The catalog tail is the commit point. Surplus bytes are invisible and
//! truncated at open. A short committed segment is never silently repaired.
use crate::model::{Location, Manifest};
use anyhow::{Context, Result, ensure};
use lru::LruCache;
use parking_lot::Mutex;
use std::{
    collections::VecDeque,
    fs::{self, File},
    io::Write,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{
            AtomicU64,
            Ordering::{Acquire, Relaxed, Release},
        },
    },
};
use uuid::Uuid;

type FrameKey = (u64, u64, u32);
type Block = (FrameKey, Arc<[u8]>);
const RANGE_BYTES: usize = 1 << 20;
const RANGE_FRAMES: usize = 32;
const RANGE_DECODED: usize = RANGE_FRAMES * TARGET;

fn frame_key(loc: Location) -> FrameKey {
    (loc.segment, loc.offset, loc.size)
}

fn stripe((segment, offset, _): FrameKey) -> usize {
    ((segment ^ offset) % 64) as usize
}

struct Frames {
    map: LruCache<FrameKey, Arc<[u8]>>,
    used: usize,
}
pub(crate) struct Cold {
    frames: Mutex<Frames>,
    // Serialize misses on the same frame, without holding the LRU lock during I/O.
    loads: [Mutex<()>; 64],
    cap: usize,
    hits: AtomicU64,
    gets: AtomicU64,
    bytes: AtomicU64,
}
impl Cold {
    pub fn new(cap: usize) -> Self {
        Self {
            frames: Mutex::new(Frames {
                map: LruCache::unbounded(),
                used: 0,
            }),
            loads: std::array::from_fn(|_| Mutex::new(())),
            cap,
            hits: AtomicU64::new(0),
            gets: AtomicU64::new(0),
            bytes: AtomicU64::new(0),
        }
    }
    pub fn stats(&self) -> serde_json::Value {
        serde_json::json!({"cached_bytes":self.frames.lock().used,"hits":self.hits.load(Relaxed),"range_requests":self.gets.load(Relaxed),"fetched_bytes":self.bytes.load(Relaxed)})
    }
    fn get(&self, key: FrameKey) -> Option<Arc<[u8]>> {
        let hit = self.frames.lock().map.get(&key).cloned()?;
        self.hits.fetch_add(1, Relaxed);
        Some(hit)
    }
    fn read(
        &self,
        log: &Log,
        loc: Location,
        bypass: bool,
        following: &mut dyn Iterator<Item = Location>,
        pending: &mut VecDeque<Block>,
    ) -> Result<Arc<[u8]>> {
        let key = frame_key(loc);
        let cache = self.cap != 0 && !bypass;
        let _loading = if cache {
            if let Some(hit) = self.get(key) {
                return Ok(hit);
            }
            let lock = self.loads[stripe(key)].lock();
            if let Some(hit) = self.get(key) {
                return Ok(hit);
            }
            Some(lock)
        } else {
            None
        };
        // The encoder packs at most TARGET bytes unless a record occupies
        // a whole frame. Charge that upper bound even for tiny records.
        let mut raw = TARGET.max(loc.len as usize);
        let mut len = loc.size as usize;
        let mut last = key;
        let mut extra = Vec::new();
        let mut held = 1u64 << stripe(key);
        for next in following {
            let frame = frame_key(next);
            if frame == last {
                continue;
            }
            raw = raw.saturating_add(TARGET.max(next.len as usize));
            if next.segment != loc.segment
                || next.offset != loc.offset + len as u64
                || next.size < HEADER as u32
                || next.size as usize > RANGE_BYTES.saturating_sub(len)
                || next.offset + u64::from(next.size) > MAX_SEALED
                || raw > RANGE_DECODED
            {
                break;
            }
            // Never wait for a second stripe while holding the first. A
            // concurrent load or an existing cache hit ends this range.
            let index = stripe(frame);
            let lock = if cache && held & (1u64 << index) == 0 {
                let Some(guard) = self.loads[index].try_lock() else {
                    break;
                };
                held |= 1u64 << index;
                Some(guard)
            } else {
                None
            };
            if cache && self.frames.lock().map.contains(&frame) {
                break;
            }
            extra.push((frame, lock));
            len += next.size as usize;
            last = frame;
        }
        let archive = log.archive.as_ref().context("segment missing")?;
        self.gets.fetch_add(1, Relaxed);
        let bytes = archive.range(&log.name(loc.segment), loc.offset, len)?;
        self.bytes.fetch_add(bytes.len() as u64, Relaxed);
        ensure!(bytes.len() == len, "invalid archive range");
        let mut remaining = RANGE_DECODED;
        let mut load = |key: FrameKey| -> Result<Arc<[u8]>> {
            let offset = (key.1 - loc.offset) as usize;
            let frame = &bytes[offset..offset + key.2 as usize];
            let block: Arc<[u8]> = decode_bounded(frame, remaining)?.into();
            remaining -= block.len();
            if cache {
                self.remember(key, &block)?;
            }
            Ok(block)
        };
        let first = load(key)?;
        for &(frame, _) in &extra {
            pending.push_back((frame, load(frame)?));
        }
        Ok(first)
    }
    fn remember(&self, key: FrameKey, block: &Arc<[u8]>) -> Result<()> {
        if block.len() <= self.cap {
            let mut frames = self.frames.lock();
            while frames.used + block.len() > self.cap || frames.map.len() >= 4096 {
                let (_, evicted) = frames.map.pop_lru().context("invalid cache size")?;
                frames.used -= evicted.len();
            }
            frames.used += block.len();
            frames.map.put(key, block.clone());
        }
        Ok(())
    }
}

pub const TARGET: usize = 128 * 1024;
const MAX_RAW: usize = 2 << 20;
const HEADER: usize = 16;
pub(crate) const MAX_SEGMENT: u64 = 256 << 20;
// A rotation can overshoot the configured target by one group. Reserve
// additional space for frame headers and worst-case compression overhead.
pub(crate) const MAX_SEALED: u64 = MAX_SEGMENT + 2 * crate::MAX_GROUP as u64;

/// Immutable storage for sealed segments, such as an object store.
/// Implementations must durably publish the entire object before returning.
/// Ranges are absolute byte offsets into an immutable, sealed segment.
pub trait Archive: Send + Sync {
    // Lets open bind the built-in directory to one absolute path. Other
    // archives have none.
    #[doc(hidden)]
    fn directory_path(&self) -> Option<&Path> {
        None
    }
    /// Check the archive at open, given the local segment directory.
    fn validate(&self, _segments: &Path) -> Result<()> {
        Ok(())
    }
    /// Store a new object. Succeed if an identical one exists, and fail
    /// rather than replace a different one.
    fn put(&self, key: &str, data: Vec<u8>) -> Result<()>;
    /// Read exactly `len` bytes at `offset`.
    fn range(&self, key: &str, offset: u64, len: usize) -> Result<Vec<u8>>;
}
/// An archive in another local or mounted directory.
pub struct Directory(pub PathBuf);
impl Directory {
    fn object_path(&self, key: &str) -> Result<PathBuf> {
        let name = Path::new(key);
        ensure!(
            name.file_name() == Some(name.as_os_str()) && !key.contains(['\\', ':', '\0']),
            "archive key must be a single filename"
        );
        Ok(self.0.join(name))
    }
}

pub(crate) fn bind_archive(
    segments: &Path,
    archive: Option<Arc<dyn Archive>>,
) -> Result<Option<Arc<dyn Archive>>> {
    ensure!(
        fs::symlink_metadata(segments)?.is_dir(),
        "segments must be a directory, not a symlink"
    );
    let Some(mut archive) = archive else {
        return Ok(None);
    };
    if let Some(path) = archive.directory_path() {
        archive = Arc::new(Directory(std::path::absolute(path)?));
    }
    archive.validate(segments)?;
    Ok(Some(archive))
}

pub(crate) fn check_archive_paths(segments: &Path, archive: &Path) -> Result<()> {
    // Canonical paths can differ for aliases such as Unix bind mounts.
    // Unlinking the hot copy would then also delete the archive object.
    #[cfg(unix)]
    let same = {
        use std::os::unix::fs::MetadataExt;
        let hot = fs::symlink_metadata(segments)?;
        let cold = fs::metadata(archive)?;
        ensure!(hot.is_dir() && cold.is_dir(), "invalid segment directory");
        (hot.dev(), hot.ino()) == (cold.dev(), cold.ino())
    };
    #[cfg(not(unix))]
    let same = segments.canonicalize()? == archive.canonicalize()?;
    ensure!(!same, "archive cannot be the hot segment directory");
    Ok(())
}

impl Archive for Directory {
    fn directory_path(&self) -> Option<&Path> {
        Some(&self.0)
    }
    fn validate(&self, segments: &Path) -> Result<()> {
        crate::storage::private_dir(&self.0)?;
        check_archive_paths(segments, &self.0)
    }
    fn put(&self, key: &str, data: Vec<u8>) -> Result<()> {
        let target = self.object_path(key)?;
        let mut tmp = tempfile::NamedTempFile::new_in(&self.0)?;
        tmp.write_all(&data)?;
        tmp.as_file().sync_all()?;
        if let Err(e) = tmp.persist_noclobber(&target) {
            if e.error.kind() != std::io::ErrorKind::AlreadyExists {
                return Err(e.error.into());
            }
            // A crash can occur between publishing a segment and committing
            // the high-water mark. Only accept an identical existing object.
            let file = crate::storage::private_file().read(true).open(&target)?;
            ensure!(
                file.metadata()?.len() == data.len() as u64,
                "archive key collision"
            );
            let mut hash = blake3::Hasher::new();
            hash.update_reader(file)?;
            ensure!(
                hash.finalize() == blake3::hash(&data),
                "archive key collision"
            );
        }
        sync_dir(&self.0)
    }
    fn range(&self, key: &str, offset: u64, len: usize) -> Result<Vec<u8>> {
        read_at(
            &crate::storage::private_file()
                .read(true)
                .open(self.object_path(key)?)?,
            offset,
            len,
        )
    }
}

#[test]
fn archive_keys_must_be_plain_filenames() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let archive = Directory(tmp.path().join("cold"));
    fs::create_dir(&archive.0)?;
    let outside = tmp.path().join("outside");
    for key in [
        "",
        ".",
        "..",
        "../outside",
        "./file",
        "nested/file",
        "file/",
        r"..\outside",
        r"C:\outside",
        outside.to_str().unwrap(),
    ] {
        assert!(archive.put(key, vec![1]).is_err());
        assert!(
            archive
                .range(key, 0, 1)
                .unwrap_err()
                .to_string()
                .contains("single filename")
        );
    }
    assert!(!outside.exists());
    assert!(fs::read_dir(&archive.0)?.next().is_none());
    archive.put("valid-1.lfs", vec![3])?;
    assert_eq!(archive.range("valid-1.lfs", 0, 1)?, [3]);
    Ok(())
}

pub(crate) fn sync_dir(dir: &Path) -> Result<()> {
    #[cfg(unix)]
    File::open(dir)?.sync_all()?;
    Ok(())
}

fn read_at(file: &File, offset: u64, len: usize) -> Result<Vec<u8>> {
    let mut bytes = vec![0; len];
    #[cfg(unix)]
    std::os::unix::fs::FileExt::read_exact_at(file, &mut bytes, offset)?;
    #[cfg(windows)]
    {
        use std::os::windows::fs::FileExt;
        let mut done = 0;
        while done < len {
            let n = file.seek_read(&mut bytes[done..], offset + done as u64)?;
            ensure!(n > 0, "short read");
            done += n;
        }
    }
    Ok(bytes)
}

pub(crate) struct Log {
    pub dir: PathBuf,
    pub cold: Cold,
    pub store: Uuid,
    pub archive: Option<Arc<dyn Archive>>,
    pub archived: AtomicU64,
}

impl Log {
    pub fn mark_archived(&self, segment: u64) {
        self.archived.store(segment, Release);
    }

    fn archived(&self, segment: u64) -> bool {
        segment <= self.archived.load(Acquire)
    }

    pub fn name(&self, segment: u64) -> String {
        format!("{}-{segment:016x}.lfs", self.store.simple())
    }
    pub fn path(&self, segment: u64) -> PathBuf {
        self.dir.join(self.name(segment))
    }

    pub fn recover(&self, m: &Manifest) -> Result<File> {
        ensure!(
            m.archived < m.segment && m.segment < u64::MAX && m.tail <= MAX_SEALED,
            "invalid segment manifest"
        );
        ensure!(
            m.archived == 0 || self.archive.is_some(),
            "store requires archive configuration"
        );
        // A rotation publishes the new segment before any command can use
        // it. A nonempty successor suggests a mismatched catalog or restore.
        let orphan = self.path(m.segment + 1);
        let mut dirty = match fs::symlink_metadata(&orphan) {
            Ok(info) => {
                ensure!(
                    info.is_file() && info.len() == 0,
                    "unexpected successor segment"
                );
                fs::remove_file(orphan)?;
                true
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => false,
            Err(e) => return Err(e.into()),
        };
        // A crash between archive publication and unlink can leave a copy.
        // Ignore it for reads but preserve it for recovery. Opening a store
        // does not establish that its configured archive is reachable.
        let path = self.path(m.segment);
        dirty |= m.tail == 0 && !path.try_exists()?;
        let file = crate::storage::private_file()
            .read(true)
            .append(true)
            .create(m.tail == 0)
            .open(&path)?;
        let length = super::writable_len(&file)?;
        ensure!(length >= m.tail, "committed segment is truncated");
        if length > m.tail {
            file.set_len(m.tail)?;
            file.sync_all()?;
        }
        if dirty {
            sync_dir(&self.dir)?;
        }
        Ok(file)
    }

    pub fn rotate(&self, m: &mut Manifest) -> Result<File> {
        m.segment += 1;
        m.tail = 0;
        let f = crate::storage::private_file()
            .create_new(true)
            .append(true)
            .read(true)
            .open(self.path(m.segment))?;
        f.sync_all()?;
        sync_dir(&self.dir)?;
        Ok(f)
    }
}

/// Compress into the uncommitted group buffer. A frame is independently
/// decodable even when the writer reuses its compression context.
pub(crate) fn frame(
    data: &[u8],
    buf: &mut Vec<u8>,
    compressor: &mut zstd::bulk::Compressor<'_>,
) -> Result<u32> {
    ensure!(data.len() <= MAX_RAW, "oversize body");
    let header = buf.len();
    buf.reserve(HEADER + zstd::zstd_safe::compress_bound(data.len()));
    buf.extend_from_slice(b"LFB1");
    buf.resize(header + HEADER, 0);
    let mut dest = std::io::Cursor::new(&mut *buf);
    dest.set_position((header + HEADER) as u64);
    compressor.compress_to_buffer(data, &mut dest)?;
    let size = (buf.len() - header) as u32;
    let crc = crc32fast::hash(&buf[header + HEADER..]);
    buf[header + 4..header + 8].copy_from_slice(&size.to_le_bytes());
    buf[header + 8..header + 12].copy_from_slice(&(data.len() as u32).to_le_bytes());
    buf[header + 12..header + HEADER].copy_from_slice(&crc.to_le_bytes());
    Ok(size)
}

/// Serialize a batch into contiguous independent frames. Write once per group.
pub(crate) fn encode(
    mut data: &[u8],
    mut lengths: &[usize],
    segment: u64,
    base: u64,
    pending: &mut crate::session::Pending<'_>,
) -> Result<Vec<Location>> {
    let mut locs = Vec::with_capacity(lengths.len());
    let buf = &mut pending.frames;
    while let Some((&first, rest)) = lengths.split_first() {
        let mut bytes = first;
        let mut count = 1;
        for &len in rest {
            if bytes + len > TARGET {
                break;
            }
            bytes += len;
            count += 1;
        }
        let offset = base + buf.len() as u64;
        let size = frame(&data[..bytes], buf, pending.compressor)?;
        let mut start = 0;
        for &len in &lengths[..count] {
            let len = len as u32;
            locs.push(Location {
                segment,
                offset,
                size,
                start,
                len,
            });
            start += len;
        }
        lengths = &lengths[count..];
        data = &data[bytes..];
    }
    Ok(locs)
}

/// Inspect the exact buffer that will be uploaded, outside the writer lock.
/// Checking against the catalog also detects a missing *whole* final frame.
pub(crate) fn sealed_bytes(file: &File, expected: u64) -> Result<Vec<u8>> {
    ensure!(
        (1..=MAX_SEALED).contains(&expected) && file.metadata()?.len() == expected,
        "sealed segment length differs from catalog"
    );
    let bytes = read_at(file, 0, usize::try_from(expected)?)?;
    let mut rest = bytes.as_slice();
    while !rest.is_empty() {
        let (size, _) = frame_header(rest)?;
        let (frame, next) = rest.split_at_checked(size).context("truncated frame")?;
        decode(frame)?;
        rest = next;
    }
    Ok(bytes)
}

fn frame_header(bytes: &[u8]) -> Result<(usize, usize)> {
    ensure!(
        bytes.len() >= HEADER && &bytes[..4] == b"LFB1",
        "invalid frame"
    );
    let size = u32::from_le_bytes(bytes[4..8].try_into()?) as usize;
    ensure!((HEADER..=MAX_RAW + 65536).contains(&size), "bad block size");
    let len = u32::from_le_bytes(bytes[8..12].try_into()?) as usize;
    Ok((size, len))
}

fn check_location(loc: Location) -> Result<()> {
    ensure!(
        (HEADER..=MAX_RAW + 65536).contains(&(loc.size as usize)),
        "bad block size"
    );
    ensure!(
        loc.offset
            .checked_add(u64::from(loc.size))
            .is_some_and(|end| end <= MAX_SEALED),
        "bad block offset"
    );
    Ok(())
}

// Repack verifies both stores, so a preserved frame need not be decompressed
// again just to find its boundaries.
pub(super) fn read_frame(file: &File, loc: Location) -> Result<(Vec<u8>, usize)> {
    check_location(loc)?;
    let bytes = read_at(file, loc.offset, loc.size as usize)?;
    let (size, len) = frame_header(&bytes)?;
    ensure!(
        bytes.len() == size && len <= MAX_RAW,
        "invalid frame lengths"
    );
    Ok((bytes, len))
}

pub(crate) fn decode(bytes: &[u8]) -> Result<Vec<u8>> {
    decode_bounded(bytes, MAX_RAW)
}

fn decode_bounded(bytes: &[u8], remaining: usize) -> Result<Vec<u8>> {
    let (size, len) = frame_header(bytes)?;
    ensure!(
        bytes.len() == size && len <= MAX_RAW.min(remaining),
        "invalid frame lengths"
    );
    ensure!(
        crc32fast::hash(&bytes[HEADER..]) == u32::from_le_bytes(bytes[12..16].try_into()?),
        "frame checksum mismatch"
    );
    let raw = zstd::bulk::decompress(&bytes[HEADER..], len)?;
    ensure!(raw.len() == len, "frame length mismatch");
    Ok(raw)
}

/// One descriptor and one bounded run of adjacent, requested cold frames.
/// Opening before unlink is safe on Unix. After unlink, the object is durable.
#[derive(Default)]
pub(crate) struct Reader {
    file: Option<(u64, File)>,
    block: Option<Block>,
    pending: VecDeque<Block>,
    bypass: bool,
}
impl Reader {
    pub fn verifying() -> Self {
        Self {
            bypass: true,
            ..Self::default()
        }
    }
    /// Visit records in physical event order. Only cold segments need
    /// lookahead. Count distinct frames, but validate every body slice.
    pub fn verify_bodies(
        log: &Log,
        m: &Manifest,
        locations: impl Iterator<Item = Result<Location>>,
    ) -> Result<u64> {
        let mut reader = Self::verifying();
        // A valid frame checksum cannot detect an event that points at
        // another valid JSON slice. Physical appends leave no gaps.
        let (mut segment, mut offset, mut start) = (1, 0, 0);
        let mut visit = |loc: Location, following: &[Location]| -> Result<()> {
            if loc.segment != segment {
                ensure!(
                    loc.segment == segment + 1 && offset != 0 && start == 0,
                    "invalid segment order"
                );
                segment = loc.segment;
                offset = 0;
            }
            ensure!(
                loc.offset == offset && loc.start == start,
                "noncontiguous event body"
            );
            reader.page_body(log, loc, following.iter().copied())?;
            start += loc.len;
            let (_, block) = reader.block.as_ref().context("missing decoded frame")?;
            if start as usize == block.len() {
                start = 0;
                offset += u64::from(loc.size);
            }
            Ok(())
        };
        let mut locations = locations.peekable();
        // A snapshot is sufficient to plan the lookahead. The actual read
        // rechecks publication in case a segment was archived meanwhile.
        let archived = log.archived.load(Acquire);
        let mut rows = Vec::new();
        let mut count = 0;
        while let Some(loc) = locations.next() {
            let loc = loc?;
            if loc.segment > archived {
                visit(loc, &[])?;
                count += 1;
                continue;
            }
            rows.push(loc);
            let mut frames = 1;
            let mut last = frame_key(loc);
            // At most 100 rows per append. Bound the buffer independently
            // of the frame count, even for a catalog with duplicate offsets.
            while rows.len() < RANGE_FRAMES * 100
                && let Some(Ok(next)) = locations.peek()
                && next.segment == loc.segment
            {
                let key = frame_key(*next);
                if key != last {
                    if frames == RANGE_FRAMES {
                        break;
                    }
                    frames += 1;
                    last = key;
                }
                rows.push(*next);
                locations.next();
            }
            for (i, &row) in rows.iter().enumerate() {
                visit(row, &rows[i + 1..])?;
            }
            count += rows.len() as u64;
            rows.clear();
        }
        // Rotation publishes an empty successor as the new active segment.
        ensure!(
            start == 0
                && ((segment == m.segment && offset == m.tail)
                    || (segment + 1 == m.segment && offset != 0 && m.tail == 0)),
            "event bodies do not cover the committed tail"
        );
        Ok(count)
    }
    pub fn body(&mut self, log: &Log, loc: Location) -> Result<serde_json::Value> {
        self.page_body(log, loc, std::iter::empty())
    }
    pub fn page_body(
        &mut self,
        log: &Log,
        loc: Location,
        mut following: impl Iterator<Item = Location>,
    ) -> Result<serde_json::Value> {
        let key = frame_key(loc);
        if self.block.as_ref().is_none_or(|(k, _)| *k != key) {
            check_location(loc)?;
            if log.archived(loc.segment) {
                self.file = None;
            } else if self.file.as_ref().map(|(id, _)| *id) != Some(loc.segment) {
                self.file = match crate::storage::private_file()
                    .read(true)
                    .open(log.path(loc.segment))
                {
                    Ok(file) => {
                        #[cfg(target_os = "linux")]
                        {
                            // Best effort. Point reads rarely need adjacent frames.
                            let _ = rustix::fs::fadvise(&file, 0, None, rustix::fs::Advice::Random);
                        }
                        Some((loc.segment, file))
                    }
                    // Publication can race with open. Only trust a missing
                    // hot file if the archive commit actually took place.
                    Err(e)
                        if e.kind() == std::io::ErrorKind::NotFound
                            && log.archived(loc.segment) =>
                    {
                        None
                    }
                    Err(e) => return Err(e.into()),
                };
            }
            self.block = None;
            let block = match &self.file {
                Some((_, f)) => decode(&read_at(f, loc.offset, loc.size as usize)?)?.into(),
                None => match self.pending.pop_front() {
                    Some((frame, block)) => {
                        ensure!(frame == key, "unexpected frame order");
                        block
                    }
                    None => {
                        log.cold
                            .read(log, loc, self.bypass, &mut following, &mut self.pending)?
                    }
                },
            };
            self.block = Some((key, block));
        }
        let raw = &self.block.as_ref().unwrap().1;
        let start = loc.start as usize;
        let end = start
            .checked_add(loc.len as usize)
            .context("bad body length")?;
        let fields: serde_json::Value =
            serde_json::from_slice(raw.get(start..end).context("bad body range")?)?;
        ensure!(
            fields
                .as_array()
                .is_some_and(|a| a.len() == 2 && !a[0].is_null() && a[1].is_object()),
            "invalid body envelope"
        );
        Ok(fields)
    }
}
