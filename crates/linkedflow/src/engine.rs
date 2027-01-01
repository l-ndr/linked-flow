//! The handle to one open store: its options, opening and recovery, and the commit that
//! every write goes through.

use crate::{
    model::{Fault, Manifest, Write, require},
    search::{indexing, postings, vector},
    session::{Pending, append, create, insert, metadata, preview},
    storage::{
        ACTIVITY, Archive, CATALOG, CHANGES, CREATED, EVENTS, FORKS, IDS, PENDING, ROOT, SESSIONS,
        SKETCHES, TITLES, VECTORS, WAITING, group, lock_store,
        log::{self, Log, sync_dir},
        migrate, pack, private_dir, private_file, save_manifest, writable_len,
    },
};
use anyhow::{Context, Result, ensure};
use parking_lot::Mutex;
use redb::{Database, ReadableTable, WriteTransaction};
use serde_json::Value;
use std::{
    fs::{self, File},
    io::Write as _,
    path::Path,
    sync::Arc,
};
use uuid::Uuid;

/// Store identity settings and per-handle cache budgets. The byte budgets
/// exclude requests, decoded results, write buffers and the OS page cache.
pub struct Options {
    /// Stored on creation and checked on subsequent opens. Defaults to `external-384`.
    pub embedding_model: String,
    /// Catalog page cache, at least 1 MiB. Defaults to 32 MiB.
    pub cache_bytes: usize,
    /// Immutable signature pages for approximate retrieval. Defaults to 32 MiB.
    pub sketch_cache_bytes: usize,
    /// Cache for archived frames. Zero disables it.
    pub cold_cache_bytes: usize,
    /// Rotation target for transcript files, from 4 KiB to 256 MiB.
    pub segment_bytes: u64,
    /// Storage for sealed segments. Keep the same namespace across opens.
    pub archive: Option<Arc<dyn Archive>>,
}
impl Default for Options {
    fn default() -> Self {
        Self {
            embedding_model: "external-384".into(),
            cache_bytes: 32 << 20,
            sketch_cache_bytes: 32 << 20,
            cold_cache_bytes: 0,
            segment_bytes: 32 << 20,
            archive: None,
        }
    }
}
pub(crate) struct Writer {
    pub(crate) m: Manifest,
    pub(crate) file: File,
    pub(crate) compressor: zstd::bulk::Compressor<'static>,
    pub(crate) failed: bool,
}
impl Writer {
    pub(crate) fn ready(&self) -> Result<()> {
        ensure!(!self.failed, "writer requires recovery");
        Ok(())
    }
    // A commit that fails leaves the cached manifest in doubt, so the
    // writer stays fenced until the store is reopened.
    pub(crate) fn commit(&mut self, tx: WriteTransaction) -> Result<()> {
        self.failed = true;
        tx.commit()?;
        self.failed = false;
        Ok(())
    }
}

/// An exclusive handle to one database directory. Drop it to release the file lock.
pub struct Engine {
    pub(crate) model: String,
    pub(crate) db: Database,
    pub(crate) log: Log,
    pub(crate) sketches: vector::Cache,
    pub(crate) terms: postings::Shared,
    pub(crate) writer: Mutex<Writer>,
    pub(crate) group: group::Group,
    pub(crate) indexing: indexing::Indexing,
    pub(crate) archive_lock: Mutex<()>,
    pub(crate) segment_bytes: u64,
    _lock: File,
}

impl Engine {
    /// Create or open a store with [`Options::default`]. To adopt an existing
    /// store's model identifier, use [`Self::open_existing`].
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        Self::with_options(path, Options::default())
    }
    /// Open a local database without creating an empty store on a typo.
    /// Adopt the model recorded by the original producer.
    pub fn open_existing(path: impl AsRef<Path>) -> Result<Self> {
        Self::open_inner(path.as_ref(), Options::default(), true, true, None)
    }
    /// Adopt the stored model, checking the expected identity before recovery.
    pub fn open_existing_pinned(path: impl AsRef<Path>, store: Uuid) -> Result<Self> {
        Self::open_inner(path.as_ref(), Options::default(), true, true, Some(store))
    }
    /// Open the configured store or initialize it if missing.
    pub fn with_options(path: impl AsRef<Path>, opts: Options) -> Result<Self> {
        Self::open_inner(path.as_ref(), opts, false, false, None)
    }
    /// Require the catalog and the configured model. Deployment mode never
    /// bootstraps an empty database when the data volume is absent.
    pub fn open_existing_with_options(path: impl AsRef<Path>, opts: Options) -> Result<Self> {
        Self::open_inner(path.as_ref(), opts, true, false, None)
    }
    /// Require an existing store and verify its identity under the file
    /// lock before recovering the segment tail or removing an orphan.
    pub fn open_pinned(path: impl AsRef<Path>, opts: Options, store: Uuid) -> Result<Self> {
        Self::open_inner(path.as_ref(), opts, true, false, Some(store))
    }
    /// Stays the same when the directory moves or a snapshot is restored.
    pub fn store_id(&self) -> Uuid {
        self.log.store
    }
    /// A busy writer may be syncing. A failed writer stays fenced until reopen.
    pub fn writer_available(&self) -> bool {
        self.writer.try_lock().is_none_or(|writer| !writer.failed)
    }
    fn open_inner(
        root: &Path,
        opts: Options,
        existing: bool,
        adopt_model: bool,
        expected: Option<Uuid>,
    ) -> Result<Self> {
        let root = std::path::absolute(root)?;
        if existing {
            ensure!(
                root.join("index.redb").is_file(),
                "missing catalog, run init first"
            )
        }

        ensure!(
            (4096..=log::MAX_SEGMENT).contains(&opts.segment_bytes),
            "segment size outside 4 KiB..256 MiB"
        );
        ensure!(opts.cache_bytes >= 1 << 20, "cache must be at least 1 MiB");
        require(
            !opts.embedding_model.trim().is_empty() && opts.embedding_model.len() <= 256,
            "invalid embedding model name",
        )?;
        private_dir(&root)?;
        let lock = lock_store(&root)?;
        let dir = root.join("segments");
        private_dir(&dir)?;
        let archive = log::bind_archive(&dir, opts.archive)?;
        let catalog = private_file()
            .read(true)
            .write(true)
            .create(!existing)
            .truncate(false)
            .open(root.join("index.redb"))?;
        // redb would otherwise initialize a truncated catalog even on a strict open.
        ensure!(writable_len(&catalog)? != 0 || !existing, "empty catalog");
        let db = Database::builder()
            .set_cache_size(opts.cache_bytes)
            .create_with_backend(redb::backends::FileBackend::new(catalog))?;
        let tx = db.begin_write()?;
        let mut table = tx.open_table(ROOT)?;
        let state = table
            .get(0)?
            .map(|v| {
                // Tuple-key tables require an exclusive conversion before normal access.
                if matches!(v.value().first(), Some(2..=7)) {
                    anyhow::bail!(
                        "offline upgrade required. Back up first, then run lf DATABASE upgrade"
                    );
                }
                migrate::manifest(v.value())
            })
            .transpose()?;
        let initialize = state.is_none();
        let m = match state {
            Some(m) => {
                ensure!(
                    expected.is_none_or(|id| id == m.store),
                    "store UUID mismatch"
                );
                ensure!(
                    adopt_model || m.model == opts.embedding_model,
                    "embedding model differs from store"
                );
                indexing::check_catalog(&tx, &m)?;
                m
            }
            None => {
                // open_table may have created ROOT in this transaction.
                // Never mix a new store identity with an existing catalog.
                use redb::{ReadableTableMetadata, TableHandle};
                ensure!(
                    !existing
                        && table.is_empty()?
                        && tx.list_tables()?.all(|t| t.name() == ROOT.name())
                        && tx.list_multimap_tables()?.next().is_none(),
                    "missing manifest"
                );
                ensure!(
                    fs::read_dir(&dir)?.next().is_none(),
                    "catalog missing for existing segments"
                );
                let m = Manifest {
                    version: CATALOG,
                    model: opts.embedding_model.clone(),
                    store: Uuid::new_v4(),
                    seq: 0,
                    segment: 1,
                    tail: 0,
                    last_append: 0,
                    archived: 0,
                    pending_text: false,
                };
                table.insert(0, pack(&m)?.as_slice())?;
                tx.open_table(SESSIONS)?;
                tx.open_table(IDS)?;
                tx.open_table(EVENTS)?;
                metadata::init(&tx)?;
                tx.open_table(ACTIVITY)?;
                tx.open_table(WAITING)?;
                tx.open_table(FORKS)?;
                tx.open_table(CHANGES)?;
                tx.open_table(VECTORS)?;
                tx.open_table(PENDING)?;
                tx.open_table(SKETCHES)?;
                tx.open_table(postings::RUNS)?;
                tx.open_table(indexing::QUEUE)?;
                tx.open_table(preview::RECENT)?;
                tx.open_table(TITLES)?;
                tx.open_table(CREATED)?;
                m
            }
        };
        drop(table);
        if initialize {
            tx.commit()?;
            sync_dir(&root)?;
        } else {
            // Opening an existing local database is a read unless recovery is needed.
            tx.abort()?;
        }
        let log = Log {
            dir,
            store: m.store,
            archived: m.archived.into(),
            archive,
            cold: log::Cold::new(opts.cold_cache_bytes),
        };
        let file = log.recover(&m)?;
        Ok(Self {
            model: m.model.clone(),
            group: group::Group::default(),
            indexing: indexing::Indexing::default(),
            db,
            log,
            sketches: vector::Cache::new(opts.sketch_cache_bytes),
            terms: postings::Cache::new(opts.cache_bytes),
            writer: Mutex::new(Writer {
                m,
                file,
                compressor: zstd::bulk::Compressor::new(3)?,
                failed: false,
            }),
            archive_lock: Mutex::new(()),
            segment_bytes: opts.segment_bytes,
            _lock: lock,
        })
    }

    /// Commit one command. Concurrent callers can share a storage barrier.
    /// Validation and conflict errors can be downcast to [`Fault`].
    pub fn write(&self, cmd: Write) -> Result<Value> {
        self.write_group(vec![cmd])?
            .pop()
            .context("missing group commit result")?
            .map_err(Into::into)
    }

    /// One durable barrier for several independent clients. Conflict and
    /// validation errors affect only their own request. Any I/O failure
    /// fails the whole group and fences the writer until recovery.
    pub fn write_group(&self, commands: Vec<Write>) -> Result<Vec<Result<Value, Fault>>> {
        self.group.write(self, commands, false)
    }

    /// Durably commit appends and queue eligible immutable body postings.
    /// Maintains session heads, metadata and supplied vectors synchronously.
    /// Call [`Self::index_pending`] on a worker or [`Self::flush_text_index`] at a checkpoint.
    pub fn write_group_deferred(&self, commands: Vec<Write>) -> Result<Vec<Result<Value, Fault>>> {
        self.group.write(self, commands, true)
    }

    pub(crate) fn commit_mode(
        &self,
        admitted: Vec<Result<Write, Fault>>,
        bytes: usize,
        defer: bool,
    ) -> Result<Vec<Result<Value, Fault>>> {
        let mut writer = self.writer.lock();
        writer.ready()?;
        writer.failed = true;
        let result = self.commit(&mut writer, admitted, bytes, defer)?;
        writer.failed = false;
        Ok(result)
    }

    pub(crate) fn commit(
        &self,
        writer: &mut Writer,
        commands: Vec<Result<Write, Fault>>,
        bytes: usize,
        defer: bool,
    ) -> Result<Vec<Result<Value, Fault>>> {
        let mut m = writer.m.clone();
        let tx = self.db.begin_write()?;
        let mut pending = Pending {
            frames: Vec::new(),
            compressor: &mut writer.compressor,
            bytes,
            grouped: commands.len() > 1,
            singles: Default::default(),
        };
        let mut answers = Vec::with_capacity(commands.len());
        for command in commands {
            let command = match command {
                Ok(command) => command,
                Err(fault) => {
                    answers.push(Err(fault));
                    continue;
                }
            };
            // Forks, repairs and patches can read events just accepted in
            // this transaction. A session update can also change the scope.
            if !matches!(&command, Write::Append(..)) {
                pending.flush(&tx)?;
            }
            let result = match command {
                Write::Start(c) => create(&tx, &mut m, c),
                Write::Insert(id, x) => insert(&tx, &mut m, id, *x, &mut pending),
                Write::Patch(id, p) => metadata::patch(&tx, &mut m, id, p),
                Write::Update(id, p) => metadata::update(&tx, &mut m, id, p),
                Write::Append(id, b) => append(&tx, &mut m, id, b, &mut pending, None, defer),
            };
            match result {
                Ok(reply) => answers.push(Ok(reply)),
                Err(e) => answers.push(Err(e.downcast::<Fault>()?)),
            }
        }
        if m.seq == writer.m.seq {
            tx.abort()?;
            return Ok(answers);
        }
        pending.flush(&tx)?;
        let pending = pending.frames;
        if !pending.is_empty() {
            writer.file.write_all(&pending)?;
            writer.file.sync_data()?;
            m.tail += pending.len() as u64;
            if m.tail >= self.segment_bytes {
                writer.file = self.log.rotate(&mut m)?;
            }
        }
        save_manifest(&tx, &m)?;
        tx.commit()?;
        writer.m = m;
        Ok(answers)
    }
}
