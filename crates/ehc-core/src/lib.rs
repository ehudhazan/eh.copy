//! Shared core types, configuration, Windows-safe batch parser, TSV issue manifest, and wire protocol.

pub mod batch;
pub mod config;
pub mod manifest;
pub mod types;
pub mod wire;

use thiserror::Error;

#[derive(Debug, Error)]
pub enum CoreError {
    #[error("invalid size or speed value: {0}")]
    InvalidSize(String),
    #[error("invalid time format (expected HH:MM): {0}")]
    InvalidTime(String),
    #[error("invalid remote target URL: {0}")]
    InvalidRemoteUrl(String),
    #[error("invalid S3 target URL (expected s3://<bucket>[/<prefix>]): {0}")]
    InvalidS3Url(String),
    #[error("invalid codec id: {0}")]
    InvalidCodec(u8),
    #[error("config parse error: {0}")]
    ConfigParse(#[from] toml::de::Error),
    #[error("wire serialization error: {0}")]
    WireCodec(#[from] postcard::Error),
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
}
