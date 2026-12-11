use std::path::Path;

/// Known already-compressed extensions (Tier 1: 0 ns fast path).
const COMPRESSED_EXTENSIONS: &[&str] = &[
    "zip", "7z", "rar", "gz", "tgz", "zst", "zstd", "xz", "bz2", "lz4", "lzma", "cab", "mp4",
    "mkv", "mov", "avi", "webm", "m4v", "wmv", "jpg", "jpeg", "png", "webp", "avif", "gif", "heic",
    "heif", "mp3", "aac", "flac", "ogg", "opus", "m4a", "wma", "woff2", "br", "apk", "jar", "docx",
    "xlsx", "pptx",
];

/// Tier 1: Extension-based fast path (0 ns).
/// Returns `true` if the file extension indicates already-compressed data -> send `RAW`.
pub fn is_compressed_extension(path: &Path) -> bool {
    let Some(ext) = path.extension().and_then(|e| e.to_str()) else {
        return false;
    };
    let lower = ext.to_ascii_lowercase();
    COMPRESSED_EXTENSIONS.contains(&lower.as_str())
}

/// Tier 2: Magic-byte sniffing on the first up to 16 bytes.
/// Catches misnamed or extensionless compressed files -> send `RAW`.
pub fn has_compressed_magic(header: &[u8]) -> bool {
    if header.len() < 2 {
        return false;
    }

    // GZip: 1F 8B
    if header.starts_with(&[0x1F, 0x8B]) {
        return true;
    }
    // JPEG: FF D8 FF
    if header.starts_with(&[0xFF, 0xD8, 0xFF]) {
        return true;
    }
    if header.len() < 4 {
        return false;
    }
    // ZIP: 50 4B 03 04 or 50 4B 05 06
    if header.starts_with(&[0x50, 0x4B, 0x03, 0x04])
        || header.starts_with(&[0x50, 0x4B, 0x05, 0x06])
    {
        return true;
    }
    // Zstd: 28 B5 2F FD
    if header.starts_with(&[0x28, 0xB5, 0x2F, 0xFD]) {
        return true;
    }
    // LZ4 frame: 04 22 4D 18
    if header.starts_with(&[0x04, 0x22, 0x4D, 0x18]) {
        return true;
    }
    // MKV / WebM (EBML): 1A 45 DF A3
    if header.starts_with(&[0x1A, 0x45, 0xDF, 0xA3]) {
        return true;
    }
    // FLAC: 66 4C 61 43
    if header.starts_with(b"fLaC") {
        return true;
    }
    // OGG: 4F 67 67 53
    if header.starts_with(b"OggS") {
        return true;
    }
    // WOFF2: 77 4F 46 32
    if header.starts_with(b"wOF2") {
        return true;
    }
    // BZip2: 42 5A 68
    if header.starts_with(b"BZh") {
        return true;
    }
    // PNG: 89 50 4E 47 0D 0A 1A 0A
    if header.starts_with(&[0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A]) {
        return true;
    }
    // XZ: FD 37 7A 58 5A 00
    if header.starts_with(&[0xFD, 0x37, 0x7A, 0x58, 0x5A, 0x00]) {
        return true;
    }
    // 7z: 37 7A BC AF 27 1C
    if header.starts_with(&[0x37, 0x7A, 0xBC, 0xAF, 0x27, 0x1C]) {
        return true;
    }
    // RAR: 52 61 72 21 1A 07
    if header.starts_with(&[0x52, 0x61, 0x72, 0x21, 0x1A, 0x07]) {
        return true;
    }
    // MP4 / MOV: offset 4..8 == "ftyp"
    if header.len() >= 8 && &header[4..8] == b"ftyp" {
        return true;
    }
    // WebP: RIFF....WEBP
    if header.len() >= 12 && &header[0..4] == b"RIFF" && &header[8..12] == b"WEBP" {
        return true;
    }

    false
}
