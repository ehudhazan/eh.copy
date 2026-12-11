//! Topology-aware storage engine, OS fast paths, redb spill-to-disk scan index,
//! standalone copy engine, batch multi-pair runner, and issue/manifest collector.

pub mod checkpoint;
pub mod engine;
pub mod fastpath;
pub mod index;
pub mod topology;
pub mod walker;

use thiserror::Error;

pub use checkpoint::{CheckpointEntry, CheckpointJournal};
pub use engine::{CopyReport, StandaloneEngine};
pub use index::{FileEntry, ScanIndex};
pub use topology::{probe_topology, StorageTopology};

#[derive(Debug, Error)]
pub enum StorageError {
    #[error("core error: {0}")]
    Core(#[from] ehc_core::CoreError),
    #[error("redb database error: {0}")]
    Redb(String),
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
}
