//! Offline page accounting and compaction. Catalog scans wait for the
//! writer and stay off the append, startup and HTTP request paths.

use crate::{engine::Engine, search::postings};
use anyhow::Result;
use redb::{CompactionMode, DatabaseStats, ReadableDatabase, ReadableTableMetadata, TableHandle};
use serde_json::{Value, json};
use std::{collections::BTreeMap, fs};

#[derive(Default)]
struct Usage {
    len: u64,
    disk: u64,
}

impl Usage {
    fn add(&mut self, file: fs::Metadata) {
        self.len += file.len();
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            self.disk += file.blocks() * 512;
        }
        #[cfg(not(unix))]
        {
            self.disk += file.len();
        }
    }

    fn decision(&self, stats: &DatabaseStats) -> Option<CompactionMode> {
        self.choose(
            stats.allocated_pages() * stats.page_size() as u64,
            stats.fragmented_bytes(),
        )
    }

    fn choose(&self, pages: u64, fragmented: u64) -> Option<CompactionMode> {
        const MIN: u64 = 32 << 20;
        // redb counts sparse holes as free pages. Moving live pages to
        // reclaim those holes would write data without freeing disk blocks.
        let used = self.len.min(self.disk);
        let waste = fragmented.saturating_sub(self.len - used);
        let free = used.saturating_sub(pages).min(waste);
        // Preserve leaf headroom for inserts if moving whole pages suffices.
        if free >= MIN && free >= used.div_ceil(5) {
            Some(CompactionMode::Balanced)
        } else if waste >= MIN && waste >= used.div_ceil(3) {
            Some(CompactionMode::Maximum)
        } else {
            None
        }
    }
}

fn label(mode: Option<CompactionMode>) -> &'static str {
    match mode {
        Some(CompactionMode::Balanced) => "balanced",
        Some(CompactionMode::Maximum) => "maximum",
        _ => "skip",
    }
}

impl Engine {
    fn catalog_usage(&self) -> Result<Usage> {
        let mut bytes = Usage::default();
        bytes.add(fs::metadata(self.catalog_path()?)?);
        Ok(bytes)
    }

    fn allocation(&self) -> Result<(DatabaseStats, Usage)> {
        let tx = self.db.begin_write()?;
        let stats = tx.stats()?;
        let bytes = self.catalog_usage()?;
        tx.abort()?;
        Ok((stats, bytes))
    }

    /// Traverse the catalog and stat the hot files. Table totals include
    /// metadata and slack inside pages. No transcript or archive I/O.
    pub fn space(&self) -> Result<Value> {
        let _archive = self.archive_lock.lock();
        let w = self.writer.lock();
        let (stats, bytes) = self.allocation()?;
        let tx = self.db.begin_read()?;
        let mut tables = BTreeMap::<String, u64>::new();
        for handle in tx.list_tables()? {
            let name = if handle.name().starts_with(postings::PREFIX) {
                "postings"
            } else {
                handle.name()
            }
            .to_owned();
            let table = tx.open_untyped_table(handle)?.stats()?;
            *tables.entry(name).or_default() +=
                table.stored_bytes() + table.metadata_bytes() + table.fragmented_bytes();
        }
        let mut segments = Usage::default();
        for n in w.m.archived + 1..=w.m.segment {
            segments.add(fs::metadata(self.log.path(n))?);
        }
        Ok(
            json!({"live_bytes":stats.stored_bytes(),"metadata":stats.metadata_bytes(),
            "fragmentation":stats.fragmented_bytes(),"allocated_pages":stats.allocated_pages(),
            "page":stats.page_size(),"catalog_bytes":bytes.len,"catalog_disk_bytes":bytes.disk,"table_bytes":tables,
            "local_segment_bytes":segments.len,"local_segment_disk_bytes":segments.disk,"local_segments":w.m.segment-w.m.archived,
            "maintenance":label(bytes.decision(&stats))}),
        )
    }

    /// Run at a scheduled maintenance window with exclusive access. Decide
    /// from current catalog page statistics, independently of segment age.
    pub fn maintain(&mut self) -> Result<Value> {
        self.writer.get_mut().ready()?;
        let before = self.catalog_usage()?;
        let packed = self.pack_runs()?;
        let (stats, current) = self.allocation()?;
        let mode = current.decision(&stats);
        let moved = match mode {
            Some(mode) => self.compact_pages(mode)?,
            None => false,
        };
        let after = self.catalog_usage()?;
        Ok(
            json!({"mode":label(mode),"packed_runs":packed,"compacted":moved,"before_bytes":before.len,"after_bytes":after.len,
                 "before_disk_bytes":before.disk,"after_disk_bytes":after.disk}),
        )
    }

    /// Pack eligible runs and reclaim catalog pages offline. Returns true
    /// if a run was packed or redb moved pages.
    pub fn compact(&mut self) -> Result<bool> {
        let packed = self.pack_runs()?;
        Ok(self.compact_pages(CompactionMode::Maximum)? || packed > 0)
    }

    fn compact_pages(&mut self, mode: CompactionMode) -> Result<bool> {
        let writer = self.writer.get_mut();
        writer.ready()?;
        writer.failed = true;
        let moved = self.db.compact(mode)?;
        writer.failed = false;
        Ok(moved)
    }
}

#[test]
fn maintenance_avoids_small_stores_and_prefers_free_pages() {
    const MIB: u64 = 1 << 20;
    let file = |mib| Usage {
        len: mib * MIB,
        disk: mib * MIB,
    };
    assert_eq!(file(20).choose(10 * MIB, 15 * MIB), None);
    assert_eq!(file(300).choose(241 * MIB, 99 * MIB), None);
    assert_eq!(
        file(300).choose(240 * MIB, 100 * MIB),
        Some(CompactionMode::Balanced)
    );
    assert_eq!(
        file(300).choose(290 * MIB, 100 * MIB),
        Some(CompactionMode::Maximum)
    );
    let sparse = Usage {
        len: 300 * MIB,
        disk: 150 * MIB,
    };
    assert_eq!(sparse.choose(140 * MIB, 165 * MIB), None);
}
