//! QUIC + TLS 1.3 client-server transport with zero-install token pairing,
//! dedicated control stream, multiplexed data streams, and credit-based backpressure.

pub mod client;
pub mod framing;
pub mod server;
pub mod tls;

use thiserror::Error;

pub use client::{ClientTransferStats, EhcopyClient};
pub use server::{EhcopyServer, ServerHandle};
pub use tls::generate_random_token;

#[derive(Debug, Error)]
pub enum NetError {
    #[error("core error: {0}")]
    Core(#[from] ehc_core::CoreError),
    #[error("codec error: {0}")]
    Codec(#[from] ehc_codec::CodecError),
    #[error("storage error: {0}")]
    Storage(#[from] ehc_storage::StorageError),
    #[error("QUIC connection error: {0}")]
    Connection(#[from] quinn::ConnectionError),
    #[error("QUIC connect error: {0}")]
    Connect(#[from] quinn::ConnectError),
    #[error("QUIC write error: {0}")]
    Write(#[from] quinn::WriteError),
    #[error("QUIC read error: {0}")]
    ReadExact(#[from] quinn::ReadExactError),
    #[error("TLS error: {0}")]
    Tls(String),
    #[error("authentication failed: {0}")]
    AuthFailed(String),
    #[error("protocol error: {0}")]
    Protocol(String),
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
}
