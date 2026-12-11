use crate::types::{ClockInfo, CodecId, ResourceLimits};
use crate::CoreError;
use serde::{de::DeserializeOwned, Deserialize, Serialize};

/// Maximum single framed message payload (64 MiB safety cap).
pub const MAX_WIRE_FRAME_LEN: usize = 64 * 1024 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HandshakeRequest {
    pub protocol_version: u16,
    /// Random 32-byte client nonce.
    pub client_nonce: [u8; 32],
    /// Keyed BLAKE3 proof over `(cert_fingerprint || client_nonce)` keyed by derived PSK.
    pub auth_tag: [u8; 32],
    pub client_clock: ClockInfo,
    pub client_limits: ResourceLimits,
    pub target_subpath: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HandshakeResponse {
    pub accepted: bool,
    pub error: Option<String>,
    pub server_clock: ClockInfo,
    pub server_limits: ResourceLimits,
    pub initial_credit_bytes: u64,
    pub initial_credit_chunks: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileOpenRequest {
    pub file_id: u64,
    pub rel_path: String,
    pub total_size: u64,
    pub mtime_secs: i64,
    pub mode: u32,
    pub sync_check: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileOpenResponse {
    pub file_id: u64,
    pub skip_unchanged: bool,
    pub error: Option<String>,
}

/// Authoritative chunk header for the Large-File Lane.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChunkHeader {
    pub file_id: u64,
    pub byte_offset: u64,
    pub raw_len: u32,
    pub wire_len: u32,
    pub codec: CodecId,
    pub blake3_hash: [u8; 32],
}

/// Single file entry metadata inside a Small-File Lane micro-batch.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SmallBatchEntry {
    pub rel_path: String,
    pub raw_len: u32,
    pub mtime_secs: i64,
    pub mode: u32,
    pub blake3_hash: [u8; 32],
}

/// Authoritative header for a Small-File Lane micro-batch.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SmallBatchHeader {
    pub codec: CodecId,
    pub raw_total_len: u32,
    pub wire_len: u32,
    pub entries: Vec<SmallBatchEntry>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum DataMessage {
    FileOpen(FileOpenRequest),
    FileOpenAck(FileOpenResponse),
    Chunk {
        header: ChunkHeader,
        payload: Vec<u8>,
    },
    SmallBatch {
        header: SmallBatchHeader,
        payload: Vec<u8>,
    },
    FileClose {
        file_id: u64,
        mtime_secs: i64,
        mode: u32,
        preserve_meta: bool,
    },
    BatchDone,
    Ack {
        ok: bool,
        error: Option<String>,
        bytes_released: u64,
        chunks_released: u32,
    },
}

/// Encode a serializable message with a 4-byte little-endian length prefix.
pub fn encode_framed<T: Serialize>(msg: &T) -> Result<Vec<u8>, CoreError> {
    let payload = postcard::to_allocvec(msg)?;
    let len = payload.len() as u32;
    let mut out = Vec::with_capacity(4 + payload.len());
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(&payload);
    Ok(out)
}

/// Decode a payload (without the 4-byte length prefix).
pub fn decode_payload<T: DeserializeOwned>(payload: &[u8]) -> Result<T, CoreError> {
    Ok(postcard::from_bytes(payload)?)
}
