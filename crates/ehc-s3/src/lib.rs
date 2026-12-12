//! Pure-Rust S3 & S3-compatible destination engine for eh.Copy.
//!
//! Zero C/OpenSSL dependencies (uses `reqwest` + `rustls`/`ring` + pure-Rust AWS SigV4),
//! supporting AWS S3, MinIO, Cloudflare R2, DigitalOcean Spaces, Ceph, and Backblaze B2.

pub mod client;
pub mod config;
pub mod engine;
pub mod sigv4;

use thiserror::Error;

pub use client::{HeadObjectInfo, S3Client};
pub use config::{S3Auth, S3CliOverrides, S3ClientConfig};
pub use engine::{S3CopyReport, S3UploadEngine};

#[derive(Debug, Error)]
pub enum S3Error {
    #[error("S3 configuration error: {0}")]
    Config(String),
    #[error("HTTP request error: {0}")]
    Http(#[from] reqwest::Error),
    #[error("S3 API error (HTTP {status}): {message}")]
    Api {
        status: u16,
        code: String,
        message: String,
    },
    #[error("invalid S3 XML response: {0}")]
    Xml(String),
    #[error("core error: {0}")]
    Core(#[from] ehc_core::CoreError),
    #[error("storage error: {0}")]
    Storage(#[from] ehc_storage::StorageError),
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
}

impl S3Error {
    /// Returns true if this error is transient and worth retrying.
    pub fn is_retryable(&self) -> bool {
        match self {
            S3Error::Http(e) => e.is_timeout() || e.is_connect() || e.is_request(),
            S3Error::Api { status, .. } => matches!(status, 408 | 429 | 500 | 502 | 503 | 504),
            S3Error::Io(_) => true,
            _ => false,
        }
    }
}
