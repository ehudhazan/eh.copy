use crate::StorageError;
use redb::{Database, ReadableTable, ReadableTableMetadata, TableDefinition};
use serde::{Deserialize, Serialize};
use std::path::Path;
use std::sync::Mutex;

const COMPLETED_TABLE: TableDefinition<&str, &[u8]> = TableDefinition::new("completed_files");

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
struct CompletedRecord {
    size: u64,
    mtime_secs: i64,
}

/// Decoded entry read from `<state_dir>/checkpoint.redb`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckpointEntry {
    pub src: String,
    pub dst: String,
    pub size: u64,
    pub mtime_secs: i64,
}

/// Persistent ACID checkpoint journal backed by `redb` (`<state_dir>/checkpoint.redb`).
/// Enables safe Stop-All / Resume-Later across both Standalone and Client-Server modes.
pub struct CheckpointJournal {
    db: Mutex<Database>,
}

impl CheckpointJournal {
    /// Open (or create) `<state_dir>/checkpoint.redb`.
    /// When `resume` is `false`, any stale checkpoint entries from previous runs are cleared.
    pub fn open(state_dir: &Path, resume: bool) -> Result<Self, StorageError> {
        std::fs::create_dir_all(state_dir)?;
        let db_path = state_dir.join("checkpoint.redb");
        if !resume && db_path.exists() {
            let _ = std::fs::remove_file(&db_path);
        }
        let db = Database::create(&db_path).map_err(|e| StorageError::Redb(e.to_string()))?;

        // Ensure table exists
        let w = db
            .begin_write()
            .map_err(|e| StorageError::Redb(e.to_string()))?;
        {
            let _ = w
                .open_table(COMPLETED_TABLE)
                .map_err(|e| StorageError::Redb(e.to_string()))?;
        }
        w.commit().map_err(|e| StorageError::Redb(e.to_string()))?;

        Ok(Self { db: Mutex::new(db) })
    }

    fn key(src: &str, dst: &str) -> String {
        format!("{}\0{}", src, dst)
    }

    /// Returns `true` if `(src, dst)` was already completed with the exact same `size` and `mtime_secs`.
    pub fn is_completed(&self, src: &str, dst: &str, size: u64, mtime_secs: i64) -> bool {
        let db = self.db.lock().unwrap();
        let Ok(read_txn) = db.begin_read() else {
            return false;
        };
        let Ok(table) = read_txn.open_table(COMPLETED_TABLE) else {
            return false;
        };
        let k = Self::key(src, dst);
        let Ok(Some(val)) = table.get(k.as_str()) else {
            return false;
        };
        match postcard::from_bytes::<CompletedRecord>(val.value()) {
            Ok(rec) => rec.size == size && rec.mtime_secs == mtime_secs,
            Err(_) => false,
        }
    }

    /// Record a single completed file atomically.
    pub fn mark_completed(
        &self,
        src: &str,
        dst: &str,
        size: u64,
        mtime_secs: i64,
    ) -> Result<(), StorageError> {
        let rec = CompletedRecord { size, mtime_secs };
        let encoded = postcard::to_allocvec(&rec).map_err(ehc_core::CoreError::WireCodec)?;
        let k = Self::key(src, dst);

        let db = self.db.lock().unwrap();
        let write_txn = db
            .begin_write()
            .map_err(|e| StorageError::Redb(e.to_string()))?;
        {
            let mut table = write_txn
                .open_table(COMPLETED_TABLE)
                .map_err(|e| StorageError::Redb(e.to_string()))?;
            table
                .insert(k.as_str(), encoded.as_slice())
                .map_err(|e| StorageError::Redb(e.to_string()))?;
        }
        write_txn
            .commit()
            .map_err(|e| StorageError::Redb(e.to_string()))?;
        Ok(())
    }

    /// Record a batch of completed files in one ACID transaction.
    pub fn mark_completed_batch(
        &self,
        items: &[(String, String, u64, i64)],
    ) -> Result<(), StorageError> {
        if items.is_empty() {
            return Ok(());
        }
        let db = self.db.lock().unwrap();
        let write_txn = db
            .begin_write()
            .map_err(|e| StorageError::Redb(e.to_string()))?;
        {
            let mut table = write_txn
                .open_table(COMPLETED_TABLE)
                .map_err(|e| StorageError::Redb(e.to_string()))?;
            for (src, dst, size, mtime_secs) in items {
                let rec = CompletedRecord {
                    size: *size,
                    mtime_secs: *mtime_secs,
                };
                let encoded =
                    postcard::to_allocvec(&rec).map_err(ehc_core::CoreError::WireCodec)?;
                let k = Self::key(src, dst);
                table
                    .insert(k.as_str(), encoded.as_slice())
                    .map_err(|e| StorageError::Redb(e.to_string()))?;
            }
        }
        write_txn
            .commit()
            .map_err(|e| StorageError::Redb(e.to_string()))?;
        Ok(())
    }

    pub fn completed_count(&self) -> u64 {
        let db = self.db.lock().unwrap();
        let Ok(read_txn) = db.begin_read() else {
            return 0;
        };
        let Ok(table) = read_txn.open_table(COMPLETED_TABLE) else {
            return 0;
        };
        table.len().unwrap_or(0)
    }

    /// Read all completed entries from `<state_dir>/checkpoint.redb` without modifying the file.
    pub fn read_entries(state_dir: &Path) -> Result<Vec<CheckpointEntry>, StorageError> {
        let db_path = state_dir.join("checkpoint.redb");
        if !db_path.exists() {
            return Err(StorageError::Io(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                format!("checkpoint file not found: {}", db_path.display()),
            )));
        }
        let db = Database::open(&db_path).map_err(|e| StorageError::Redb(e.to_string()))?;
        let read_txn = db
            .begin_read()
            .map_err(|e| StorageError::Redb(e.to_string()))?;
        let table = read_txn
            .open_table(COMPLETED_TABLE)
            .map_err(|e| StorageError::Redb(e.to_string()))?;
        let mut entries = Vec::new();
        for item in table
            .iter()
            .map_err(|e| StorageError::Redb(e.to_string()))?
        {
            let (k, v) = item.map_err(|e| StorageError::Redb(e.to_string()))?;
            if let Ok(rec) = postcard::from_bytes::<CompletedRecord>(v.value()) {
                let key_str = k.value();
                let (src, dst) = key_str.split_once('\0').unwrap_or((key_str, ""));
                entries.push(CheckpointEntry {
                    src: src.to_string(),
                    dst: dst.to_string(),
                    size: rec.size,
                    mtime_secs: rec.mtime_secs,
                });
            }
        }
        Ok(entries)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_checkpoint_journal_persistence_and_resume() {
        let dir = tempfile::tempdir().unwrap();
        {
            let cp = CheckpointJournal::open(dir.path(), false).unwrap();
            cp.mark_completed("/src/a.txt", "/dst/a.txt", 100, 1_700_000_000)
                .unwrap();
            assert!(cp.is_completed("/src/a.txt", "/dst/a.txt", 100, 1_700_000_000));
            assert!(!cp.is_completed("/src/a.txt", "/dst/a.txt", 101, 1_700_000_000));
            assert_eq!(cp.completed_count(), 1);
        }

        // Re-open with resume=true -> entry persists and read_entries decodes it
        {
            let entries = CheckpointJournal::read_entries(dir.path()).unwrap();
            assert_eq!(entries.len(), 1);
            assert_eq!(entries[0].src, "/src/a.txt");
            assert_eq!(entries[0].dst, "/dst/a.txt");
            assert_eq!(entries[0].size, 100);
            assert_eq!(entries[0].mtime_secs, 1_700_000_000);

            let cp = CheckpointJournal::open(dir.path(), true).unwrap();
            assert!(cp.is_completed("/src/a.txt", "/dst/a.txt", 100, 1_700_000_000));
            assert_eq!(cp.completed_count(), 1);
        }

        // Re-open with resume=false -> cleared
        {
            let cp = CheckpointJournal::open(dir.path(), false).unwrap();
            assert!(!cp.is_completed("/src/a.txt", "/dst/a.txt", 100, 1_700_000_000));
            assert_eq!(cp.completed_count(), 0);
        }
    }
}
