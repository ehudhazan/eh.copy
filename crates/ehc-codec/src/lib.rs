//! Smart compression codec with 3-tier skip detection (extension, magic bytes, adaptive trial)
//! and authoritative RAW / LZ4 / Zstd framing.

pub mod skip;

use ehc_core::types::CodecId;
use std::path::Path;
use thiserror::Error;

pub use skip::{has_compressed_magic, is_compressed_extension};

/// Minimum savings threshold: compressed output must be < 90% of raw size (>= 10% savings).
const MIN_SAVINGS_NUMERATOR: usize = 9;
const MIN_SAVINGS_DENOMINATOR: usize = 10;

/// Number of chunks to skip compression after a failed trial before re-probing.
const ADAPTIVE_SKIP_CHUNKS: u32 = 4;

#[derive(Debug, Error)]
pub enum CodecError {
    #[error("LZ4 decompression failed: {0}")]
    Lz4Decompress(String),
    #[error("Zstd compression/decompression failed: {0}")]
    Zstd(#[from] std::io::Error),
    #[error("decompressed length mismatch: expected {expected}, got {actual}")]
    LengthMismatch { expected: usize, actual: usize },
}

/// Compute a 32-byte BLAKE3 hash of `data`.
pub fn blake3_hash(data: &[u8]) -> [u8; 32] {
    *blake3::hash(data).as_bytes()
}

/// Per-file adaptive compression state implementing all 3 tiers of skip detection.
#[derive(Debug, Clone)]
pub struct AdaptiveFileCodec {
    preferred: CodecId,
    force_raw: bool,
    magic_checked: bool,
    skip_remaining: u32,
}

impl AdaptiveFileCodec {
    /// Initialize adaptive codec for a file using Tier 1 (extension fast-path).
    pub fn for_path(path: &Path, preferred: CodecId) -> Self {
        let force_raw = preferred == CodecId::Raw || is_compressed_extension(path);
        Self {
            preferred,
            force_raw,
            magic_checked: force_raw,
            skip_remaining: 0,
        }
    }

    pub fn is_forced_raw(&self) -> bool {
        self.force_raw
    }

    /// Encode a chunk using Tier 2 (magic-byte sniffing on first chunk) and Tier 3 (adaptive trial).
    /// Returns `(authoritative_codec, wire_payload)`.
    pub fn encode_chunk(&mut self, raw: &[u8]) -> (CodecId, Vec<u8>) {
        if raw.is_empty() || self.force_raw {
            return (CodecId::Raw, raw.to_vec());
        }

        // Tier 2: Magic-byte sniffing on first chunk
        if !self.magic_checked {
            self.magic_checked = true;
            if has_compressed_magic(raw) {
                self.force_raw = true;
                return (CodecId::Raw, raw.to_vec());
            }
        }

        // Tier 3: Skip window after an incompressible trial chunk
        if self.skip_remaining > 0 {
            self.skip_remaining -= 1;
            return (CodecId::Raw, raw.to_vec());
        }

        // Trial probe on first 64 KiB if chunk is large, or whole chunk if small
        let probe_len = raw.len().min(64 * 1024);
        if probe_len < raw.len() {
            let probe_compressed = compress_raw_bytes(&raw[..probe_len], self.preferred);
            if let Ok(buf) = probe_compressed {
                if !meets_savings_threshold(probe_len, buf.len()) {
                    self.skip_remaining = ADAPTIVE_SKIP_CHUNKS;
                    return (CodecId::Raw, raw.to_vec());
                }
            } else {
                self.skip_remaining = ADAPTIVE_SKIP_CHUNKS;
                return (CodecId::Raw, raw.to_vec());
            }
        }

        match compress_raw_bytes(raw, self.preferred) {
            Ok(compressed) if meets_savings_threshold(raw.len(), compressed.len()) => {
                (self.preferred, compressed)
            }
            _ => {
                self.skip_remaining = ADAPTIVE_SKIP_CHUNKS;
                (CodecId::Raw, raw.to_vec())
            }
        }
    }
}

/// Compress a small-file micro-batch.
/// Compressible batches use a single Zstd frame for cross-file dictionary efficiency;
/// incompressible batches are sent `RAW`.
pub fn encode_small_batch(raw_concat: &[u8], compressible: bool) -> (CodecId, Vec<u8>) {
    if !compressible || raw_concat.is_empty() {
        return (CodecId::Raw, raw_concat.to_vec());
    }
    match compress_raw_bytes(raw_concat, CodecId::Zstd) {
        Ok(compressed) if meets_savings_threshold(raw_concat.len(), compressed.len()) => {
            (CodecId::Zstd, compressed)
        }
        _ => (CodecId::Raw, raw_concat.to_vec()),
    }
}

/// Authoritative decoder: strictly obeys `codec` without inspecting extensions or magic bytes.
pub fn decode_payload(
    codec: CodecId,
    wire_bytes: &[u8],
    expected_raw_len: usize,
) -> Result<Vec<u8>, CodecError> {
    match codec {
        CodecId::Raw => {
            if wire_bytes.len() != expected_raw_len {
                return Err(CodecError::LengthMismatch {
                    expected: expected_raw_len,
                    actual: wire_bytes.len(),
                });
            }
            Ok(wire_bytes.to_vec())
        }
        CodecId::Lz4 => {
            let out = lz4_flex::block::decompress(wire_bytes, expected_raw_len)
                .map_err(|e| CodecError::Lz4Decompress(e.to_string()))?;
            if out.len() != expected_raw_len {
                return Err(CodecError::LengthMismatch {
                    expected: expected_raw_len,
                    actual: out.len(),
                });
            }
            Ok(out)
        }
        CodecId::Zstd => {
            let out = zstd::bulk::decompress(wire_bytes, expected_raw_len)?;
            if out.len() != expected_raw_len {
                return Err(CodecError::LengthMismatch {
                    expected: expected_raw_len,
                    actual: out.len(),
                });
            }
            Ok(out)
        }
    }
}

fn meets_savings_threshold(raw_len: usize, compressed_len: usize) -> bool {
    compressed_len * MIN_SAVINGS_DENOMINATOR < raw_len * MIN_SAVINGS_NUMERATOR
}

fn compress_raw_bytes(raw: &[u8], codec: CodecId) -> Result<Vec<u8>, CodecError> {
    match codec {
        CodecId::Raw => Ok(raw.to_vec()),
        CodecId::Lz4 => Ok(lz4_flex::block::compress(raw)),
        CodecId::Zstd => Ok(zstd::bulk::compress(raw, 3)?),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_tier1_extension_skips_compression() {
        let mut codec = AdaptiveFileCodec::for_path(Path::new("archive.zst"), CodecId::Zstd);
        assert!(codec.is_forced_raw());
        let data = vec![b'A'; 128 * 1024]; // Highly compressible content, but .zst extension!
        let (used, wire) = codec.encode_chunk(&data);
        assert_eq!(used, CodecId::Raw);
        assert_eq!(wire, data);
    }

    #[test]
    fn test_tier2_magic_bytes_skip_misnamed_file() {
        let mut codec = AdaptiveFileCodec::for_path(Path::new("mystery.dat"), CodecId::Lz4);
        let mut fake_zst = vec![0x28, 0xB5, 0x2F, 0xFD];
        fake_zst.extend_from_slice(&vec![b'B'; 10_000]);
        let (used, wire) = codec.encode_chunk(&fake_zst);
        assert_eq!(used, CodecId::Raw);
        assert_eq!(wire, fake_zst);
        assert!(codec.is_forced_raw());
    }

    #[test]
    fn test_tier3_adaptive_trial_and_roundtrip() {
        // Compressible log file -> LZ4
        let mut codec = AdaptiveFileCodec::for_path(Path::new("app.log"), CodecId::Lz4);
        let text =
            b"2026-12-11 INFO eh.Copy repeating log line for compression test\n".repeat(2000);
        let (used, wire) = codec.encode_chunk(&text);
        assert_eq!(used, CodecId::Lz4);
        assert!(wire.len() < text.len() / 2);
        let decoded = decode_payload(used, &wire, text.len()).unwrap();
        assert_eq!(decoded, text);

        // Incompressible pseudo-random .bin -> falls back to RAW
        let mut bin_codec = AdaptiveFileCodec::for_path(Path::new("blob.bin"), CodecId::Zstd);
        let mut x: u64 = 0x9E37_79B9_7F4A_7C15;
        let random_bytes: Vec<u8> = (0..128 * 1024)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                (x & 0xFF) as u8
            })
            .collect();
        let (used2, wire2) = bin_codec.encode_chunk(&random_bytes);
        assert_eq!(used2, CodecId::Raw);
        assert_eq!(wire2, random_bytes);
    }

    #[test]
    fn test_small_batch_zstd_and_raw_roundtrip() {
        let payload = b"hello small file content repeated many times\n".repeat(500);
        let (c, wire) = encode_small_batch(&payload, true);
        assert_eq!(c, CodecId::Zstd);
        assert!(wire.len() < payload.len() / 2);
        assert_eq!(decode_payload(c, &wire, payload.len()).unwrap(), payload);

        let (c_raw, wire_raw) = encode_small_batch(&payload, false);
        assert_eq!(c_raw, CodecId::Raw);
        assert_eq!(
            decode_payload(c_raw, &wire_raw, payload.len()).unwrap(),
            payload
        );
    }
}
