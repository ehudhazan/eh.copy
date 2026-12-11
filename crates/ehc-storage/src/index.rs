use crate::StorageError;
use redb::{Database, TableDefinition};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

const ENTRIES_TABLE: TableDefinition<u64, &[u8]> = TableDefinition::new("scan_entries");

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileEntry {
    pub pair_index: usize,
    pub rel_path: String,
    pub src_path: PathBuf,
    pub dst_path: PathBuf,
    pub size: u64,
    pub mtime_secs: i64,
    pub mode: u32,
    pub compressible_hint: bool,
}

/// Spill-to-disk directory scan index backed by pure-Rust `redb`.
/// Keeps entries in memory until `spill_threshold` is reached, then spills seamlessly to disk.
pub struct ScanIndex {
    spill_threshold: usize,
    in_memory: Vec<FileEntry>,
    db: Option<Database>,
    db_path: Option<PathBuf>,
    state_dir: PathBuf,
    total_count: u64,
    total_bytes: u64,
}

impl ScanIndex {
    pub fn new(state_dir: &Path, spill_threshold: usize) -> Self {
        Self {
            spill_threshold: spill_threshold.max(1),
            in_memory: Vec::new(),
            db: None,
            db_path: None,
            state_dir: state_dir.to_path_buf(),
            total_count: 0,
            total_bytes: 0,
        }
    }

    pub fn len(&self) -> u64 {
        self.total_count
    }

    pub fn is_empty(&self) -> bool {
        self.total_count == 0
    }

    pub fn total_bytes(&self) -> u64 {
        self.total_bytes
    }

    pub fn is_spilled(&self) -> bool {
        self.db.is_some()
    }

    /// Push a batch of entries, automatically spilling to `redb` when exceeding `spill_threshold`.
    pub fn push(&mut self, entry: FileEntry) -> Result<(), StorageError> {
        self.total_bytes = self.total_bytes.saturating_add(entry.size);
        self.total_count += 1;

        if self.db.is_none() && self.in_memory.len() < self.spill_threshold {
            self.in_memory.push(entry);
            return Ok(());
        }

        // Spill to redb if not yet spilled
        if self.db.is_none() {
            self.init_spill_db()?;
        }

        let db = self.db.as_ref().unwrap();
        let write_txn = db
            .begin_write()
            .map_err(|e| StorageError::Redb(e.to_string()))?;
        {
            let mut table = write_txn
                .open_table(ENTRIES_TABLE)
                .map_err(|e| StorageError::Redb(e.to_string()))?;
            let encoded = postcard::to_allocvec(&entry).map_err(ehc_core::CoreError::WireCodec)?;
            table
                .insert(self.total_count - 1, encoded.as_slice())
                .map_err(|e| StorageError::Redb(e.to_string()))?;
        }
        write_txn
            .commit()
            .map_err(|e| StorageError::Redb(e.to_string()))?;

        Ok(())
    }

    fn init_spill_db(&mut self) -> Result<(), StorageError> {
        std::fs::create_dir_all(&self.state_dir)?;
        let unique = format!(
            "scan-index-{}-{}.redb",
            std::process::id(),
            chrono::Utc::now().timestamp_nanos_opt().unwrap_or(0)
        );
        let db_path = self.state_dir.join(unique);
        let db = Database::create(&db_path).map_err(|e| StorageError::Redb(e.to_string()))?;

        let write_txn = db
            .begin_write()
            .map_err(|e| StorageError::Redb(e.to_string()))?;
        {
            let mut table = write_txn
                .open_table(ENTRIES_TABLE)
                .map_err(|e| StorageError::Redb(e.to_string()))?;
            for (idx, item) in self.in_memory.drain(..).enumerate() {
                let encoded =
                    postcard::to_allocvec(&item).map_err(ehc_core::CoreError::WireCodec)?;
                table
                    .insert(idx as u64, encoded.as_slice())
                    .map_err(|e| StorageError::Redb(e.to_string()))?;
            }
        }
        write_txn
            .commit()
            .map_err(|e| StorageError::Redb(e.to_string()))?;

        self.in_memory.shrink_to_fit();
        self.db = Some(db);
        self.db_path = Some(db_path);
        Ok(())
    }

    /// Iterate over all indexed entries in bounded chunks (streaming from `redb` if spilled).
    pub fn read_range(&self, start: u64, count: u64) -> Result<Vec<FileEntry>, StorageError> {
        if start >= self.total_count || count == 0 {
            return Ok(Vec::new());
        }
        let end = (start + count).min(self.total_count);

        if let Some(db) = &self.db {
            let read_txn = db
                .begin_read()
                .map_err(|e| StorageError::Redb(e.to_string()))?;
            let table = read_txn
                .open_table(ENTRIES_TABLE)
                .map_err(|e| StorageError::Redb(e.to_string()))?;
            let mut out = Vec::with_capacity((end - start) as usize);
            for item in table
                .range(start..end)
                .map_err(|e| StorageError::Redb(e.to_string()))?
            {
                let (_k, v) = item.map_err(|e| StorageError::Redb(e.to_string()))?;
                let entry: FileEntry =
                    postcard::from_bytes(v.value()).map_err(ehc_core::CoreError::WireCodec)?;
                out.push(entry);
            }
            Ok(out)
        } else {
            Ok(self.in_memory[start as usize..end as usize].to_vec())
        }
    }
}

impl Drop for ScanIndex {
    fn drop(&mut self) {
        self.db = None;
        if let Some(path) = self.db_path.take() {
            let _ = std::fs::remove_file(path);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_scan_index_spills_to_redb_above_threshold() {
        let dir = tempfile::tempdir().unwrap();
        let mut idx = ScanIndex::new(dir.path(), 100);
        for i in 0..150u64 {
            idx.push(FileEntry {
                pair_index: 0,
                rel_path: format!("dir/file_{}.txt", i),
                src_path: PathBuf::from(format!("/src/dir/file_{}.txt", i)),
                dst_path: PathBuf::from(format!("/dst/dir/file_{}.txt", i)),
                size: 1024,
                mtime_secs: 1_700_000_000,
                mode: 0o644,
                compressible_hint: true,
            })
            .unwrap();
        }
        assert!(idx.is_spilled(), "expected spill to redb after 100 entries");
        assert_eq!(idx.len(), 150);
        assert_eq!(idx.total_bytes(), 150 * 1024);

        let chunk = idx.read_range(95, 15).unwrap();
        assert_eq!(chunk.len(), 15);
        assert_eq!(chunk[0].rel_path, "dir/file_95.txt");
        assert_eq!(chunk[14].rel_path, "dir/file_109.txt");
    }
}
