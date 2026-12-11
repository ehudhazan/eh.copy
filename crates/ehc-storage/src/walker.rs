use crate::fastpath::read_meta_mtime_mode;
use crate::index::{FileEntry, ScanIndex};
use crate::StorageError;
use ehc_codec::is_compressed_extension;
use ehc_core::manifest::{IssueReason, IssueRecord, IssueStatus};
use ehc_core::types::CopyOptions;
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Mutex;
use tokio::sync::mpsc;

/// Walk a single `(src, dst)` pair in streaming mode, sending discovered files into a bounded
/// channel so copy workers start immediately while backpressure throttles folder-listing I/O.
#[allow(clippy::too_many_arguments)]
pub fn scan_pair_streaming(
    pair_index: usize,
    src: &Path,
    dst: &Path,
    options: &CopyOptions,
    tx: &mpsc::Sender<FileEntry>,
    discovered_files: &AtomicU64,
    discovered_folders: &AtomicU64,
    discovered_bytes: &AtomicU64,
    issues: &Mutex<Vec<IssueRecord>>,
    stop_flag: &AtomicBool,
) {
    if stop_flag.load(Ordering::Relaxed) {
        return;
    }

    let meta = match if options.dereference_links {
        std::fs::metadata(src)
    } else {
        std::fs::symlink_metadata(src)
    } {
        Ok(m) => m,
        Err(e) => {
            issues.lock().unwrap().push(io_error_to_issue(&e, src, dst));
            return;
        }
    };

    if meta.file_type().is_symlink() && !options.dereference_links {
        issues.lock().unwrap().push(IssueRecord {
            status: IssueStatus::Skipped,
            reason: IssueReason::UnsupportedSymlink,
            action: "Enable --dereference-links".to_string(),
            src: src.to_string_lossy().to_string(),
            dst: dst.to_string_lossy().to_string(),
        });
        return;
    }

    if meta.is_file() {
        let rel = src
            .file_name()
            .map(|n| n.to_string_lossy().to_string())
            .unwrap_or_else(|| "file".to_string());
        let (mtime_secs, mode) = read_meta_mtime_mode(&meta);
        let size = meta.len();
        discovered_files.fetch_add(1, Ordering::Relaxed);
        discovered_bytes.fetch_add(size, Ordering::Relaxed);
        let _ = tx.blocking_send(FileEntry {
            pair_index,
            rel_path: rel,
            src_path: src.to_path_buf(),
            dst_path: dst.to_path_buf(),
            size,
            mtime_secs,
            mode,
            compressible_hint: !is_compressed_extension(src),
        });
        return;
    }

    if meta.is_dir() {
        let mut stack: Vec<(PathBuf, PathBuf, String)> =
            vec![(src.to_path_buf(), dst.to_path_buf(), String::new())];

        while let Some((cur_src, cur_dst, rel_prefix)) = stack.pop() {
            if stop_flag.load(Ordering::Relaxed) {
                return;
            }
            discovered_folders.fetch_add(1, Ordering::Relaxed);
            let read_dir = match std::fs::read_dir(&cur_src) {
                Ok(rd) => rd,
                Err(e) => {
                    issues
                        .lock()
                        .unwrap()
                        .push(io_error_to_issue(&e, &cur_src, &cur_dst));
                    continue;
                }
            };

            let mut seen_lower: HashSet<String> = HashSet::new();

            for entry_res in read_dir {
                if stop_flag.load(Ordering::Relaxed) {
                    return;
                }
                let entry = match entry_res {
                    Ok(e) => e,
                    Err(e) => {
                        issues
                            .lock()
                            .unwrap()
                            .push(io_error_to_issue(&e, &cur_src, &cur_dst));
                        continue;
                    }
                };

                let file_name = entry.file_name();
                let name_str = file_name.to_string_lossy().to_string();
                let child_src = entry.path();
                let child_dst = cur_dst.join(&file_name);
                let child_rel = if rel_prefix.is_empty() {
                    name_str.clone()
                } else {
                    format!("{}/{}", rel_prefix, name_str)
                };

                let lower = name_str.to_ascii_lowercase();
                if !seen_lower.insert(lower) {
                    issues.lock().unwrap().push(IssueRecord {
                        status: IssueStatus::Manual,
                        reason: IssueReason::CaseCollision,
                        action: "Rename DST path to avoid overwrite".to_string(),
                        src: child_src.to_string_lossy().to_string(),
                        dst: child_dst.to_string_lossy().to_string(),
                    });
                    continue;
                }

                let child_meta = match if options.dereference_links {
                    std::fs::metadata(&child_src)
                } else {
                    std::fs::symlink_metadata(&child_src)
                } {
                    Ok(m) => m,
                    Err(e) => {
                        issues
                            .lock()
                            .unwrap()
                            .push(io_error_to_issue(&e, &child_src, &child_dst));
                        continue;
                    }
                };

                if child_meta.file_type().is_symlink() && !options.dereference_links {
                    issues.lock().unwrap().push(IssueRecord {
                        status: IssueStatus::Skipped,
                        reason: IssueReason::UnsupportedSymlink,
                        action: "Enable --dereference-links".to_string(),
                        src: child_src.to_string_lossy().to_string(),
                        dst: child_dst.to_string_lossy().to_string(),
                    });
                    continue;
                }

                if child_meta.is_dir() {
                    stack.push((child_src, child_dst, child_rel));
                } else if child_meta.is_file() {
                    let (mtime_secs, mode) = read_meta_mtime_mode(&child_meta);
                    let size = child_meta.len();
                    discovered_files.fetch_add(1, Ordering::Relaxed);
                    discovered_bytes.fetch_add(size, Ordering::Relaxed);
                    if tx
                        .blocking_send(FileEntry {
                            pair_index,
                            rel_path: child_rel,
                            src_path: child_src.clone(),
                            dst_path: child_dst,
                            size,
                            mtime_secs,
                            mode,
                            compressible_hint: !is_compressed_extension(&child_src),
                        })
                        .is_err()
                    {
                        return;
                    }
                }
            }
        }
    }
}

/// Walk a single `(src, dst)` pair (file or directory tree), populating `index`
/// and recording non-fatal per-entry issues without halting.
pub fn scan_pair(
    pair_index: usize,
    src: &Path,
    dst: &Path,
    options: &CopyOptions,
    index: &mut ScanIndex,
    issues: &mut Vec<IssueRecord>,
) -> Result<(), StorageError> {
    let meta = match if options.dereference_links {
        std::fs::metadata(src)
    } else {
        std::fs::symlink_metadata(src)
    } {
        Ok(m) => m,
        Err(e) => {
            issues.push(io_error_to_issue(&e, src, dst));
            return Ok(());
        }
    };

    if meta.file_type().is_symlink() && !options.dereference_links {
        issues.push(IssueRecord {
            status: IssueStatus::Skipped,
            reason: IssueReason::UnsupportedSymlink,
            action: "Enable --dereference-links".to_string(),
            src: src.to_string_lossy().to_string(),
            dst: dst.to_string_lossy().to_string(),
        });
        return Ok(());
    }

    if meta.is_file() {
        let rel = src
            .file_name()
            .map(|n| n.to_string_lossy().to_string())
            .unwrap_or_else(|| "file".to_string());
        let (mtime_secs, mode) = read_meta_mtime_mode(&meta);
        index.push(FileEntry {
            pair_index,
            rel_path: rel,
            src_path: src.to_path_buf(),
            dst_path: dst.to_path_buf(),
            size: meta.len(),
            mtime_secs,
            mode,
            compressible_hint: !is_compressed_extension(src),
        })?;
        return Ok(());
    }

    if meta.is_dir() {
        let mut stack: Vec<(PathBuf, PathBuf, String)> =
            vec![(src.to_path_buf(), dst.to_path_buf(), String::new())];

        while let Some((cur_src, cur_dst, rel_prefix)) = stack.pop() {
            let read_dir = match std::fs::read_dir(&cur_src) {
                Ok(rd) => rd,
                Err(e) => {
                    issues.push(io_error_to_issue(&e, &cur_src, &cur_dst));
                    continue;
                }
            };

            let mut seen_lower: HashSet<String> = HashSet::new();

            for entry_res in read_dir {
                let entry = match entry_res {
                    Ok(e) => e,
                    Err(e) => {
                        issues.push(io_error_to_issue(&e, &cur_src, &cur_dst));
                        continue;
                    }
                };

                let file_name = entry.file_name();
                let name_str = file_name.to_string_lossy().to_string();
                let child_src = entry.path();
                let child_dst = cur_dst.join(&file_name);
                let child_rel = if rel_prefix.is_empty() {
                    name_str.clone()
                } else {
                    format!("{}/{}", rel_prefix, name_str)
                };

                // Detect potential case-collision on case-insensitive targets
                let lower = name_str.to_ascii_lowercase();
                if !seen_lower.insert(lower) {
                    issues.push(IssueRecord {
                        status: IssueStatus::Manual,
                        reason: IssueReason::CaseCollision,
                        action: "Rename DST path to avoid overwrite".to_string(),
                        src: child_src.to_string_lossy().to_string(),
                        dst: child_dst.to_string_lossy().to_string(),
                    });
                    continue;
                }

                let child_meta = match if options.dereference_links {
                    std::fs::metadata(&child_src)
                } else {
                    std::fs::symlink_metadata(&child_src)
                } {
                    Ok(m) => m,
                    Err(e) => {
                        issues.push(io_error_to_issue(&e, &child_src, &child_dst));
                        continue;
                    }
                };

                if child_meta.file_type().is_symlink() && !options.dereference_links {
                    issues.push(IssueRecord {
                        status: IssueStatus::Skipped,
                        reason: IssueReason::UnsupportedSymlink,
                        action: "Enable --dereference-links".to_string(),
                        src: child_src.to_string_lossy().to_string(),
                        dst: child_dst.to_string_lossy().to_string(),
                    });
                    continue;
                }

                if child_meta.is_dir() {
                    stack.push((child_src, child_dst, child_rel));
                } else if child_meta.is_file() {
                    let (mtime_secs, mode) = read_meta_mtime_mode(&child_meta);
                    index.push(FileEntry {
                        pair_index,
                        rel_path: child_rel,
                        src_path: child_src.clone(),
                        dst_path: child_dst,
                        size: child_meta.len(),
                        mtime_secs,
                        mode,
                        compressible_hint: !is_compressed_extension(&child_src),
                    })?;
                }
            }
        }
    }

    Ok(())
}

pub fn io_error_to_issue(err: &std::io::Error, src: &Path, dst: &Path) -> IssueRecord {
    use std::io::ErrorKind;
    let (status, reason, action) = match err.kind() {
        ErrorKind::PermissionDenied => (
            IssueStatus::Manual,
            IssueReason::PermissionDenied,
            format!("Check permissions ({})", err),
        ),
        ErrorKind::WouldBlock => (
            IssueStatus::Retry,
            IssueReason::LockedSource,
            "Retry later when app closes".to_string(),
        ),
        _ => (
            IssueStatus::Retry,
            IssueReason::IoError,
            format!("Retry I/O error: {}", err),
        ),
    };

    IssueRecord {
        status,
        reason,
        action,
        src: src.to_string_lossy().to_string(),
        dst: dst.to_string_lossy().to_string(),
    }
}
