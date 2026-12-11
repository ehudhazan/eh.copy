use std::fs::File;
use std::io;
use std::path::Path;

/// Pre-allocate target file space once before writing chunks (uses `fallocate` on Linux).
pub fn preallocate_file(file: &File, len: u64) -> io::Result<()> {
    if len == 0 {
        return Ok(());
    }
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::io::AsRawFd;
        let rc = unsafe { libc::fallocate(file.as_raw_fd(), 0, 0, len as libc::off_t) };
        if rc == 0 {
            return Ok(());
        }
        // Fallback to set_len on filesystems without fallocate support
    }
    file.set_len(len)
}

/// Attempt OS-native zero-copy fast path (`copy_file_range` on Linux).
/// Returns `Some(Ok(bytes))` if handled, `None` if unsupported (caller falls back to slab copy).
#[cfg(target_os = "linux")]
pub fn try_copy_file_range(src: &File, dst: &File, len: u64) -> Option<io::Result<u64>> {
    use std::os::unix::io::AsRawFd;
    if len == 0 {
        return Some(Ok(0));
    }
    let src_fd = src.as_raw_fd();
    let dst_fd = dst.as_raw_fd();
    let mut off_in: libc::loff_t = 0;
    let mut off_out: libc::loff_t = 0;
    let mut remaining = len;
    let mut copied_total = 0u64;

    while remaining > 0 {
        let chunk = remaining.min(128 * 1024 * 1024) as usize;
        let n =
            unsafe { libc::copy_file_range(src_fd, &mut off_in, dst_fd, &mut off_out, chunk, 0) };
        if n < 0 {
            let err = io::Error::last_os_error();
            let raw = err.raw_os_error().unwrap_or(0);
            if copied_total == 0
                && matches!(
                    raw,
                    libc::EXDEV | libc::ENOSYS | libc::EOPNOTSUPP | libc::EINVAL
                )
            {
                return None;
            }
            return Some(Err(err));
        }
        if n == 0 {
            break;
        }
        let n_u64 = n as u64;
        copied_total += n_u64;
        remaining = remaining.saturating_sub(n_u64);
    }

    Some(Ok(copied_total))
}

#[cfg(not(target_os = "linux"))]
pub fn try_copy_file_range(_src: &File, _dst: &File, _len: u64) -> Option<io::Result<u64>> {
    None
}

/// Check if a relative path segment contains Windows-illegal characters (`:*?"<>|`).
pub fn has_illegal_windows_chars(rel_path: &str) -> bool {
    rel_path
        .chars()
        .any(|c| matches!(c, ':' | '*' | '?' | '"' | '<' | '>' | '|'))
}

/// Preserve mtime and permissions when `--preserve-meta` is enabled.
pub fn apply_metadata(dst: &Path, mtime_secs: i64, mode: u32) -> io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if mode != 0 {
            let _ = std::fs::set_permissions(dst, std::fs::Permissions::from_mode(mode));
        }
        let c_path = std::ffi::CString::new(dst.as_os_str().as_encoded_bytes())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "interior NUL in path"))?;
        let times = [
            libc::timespec {
                tv_sec: mtime_secs,
                tv_nsec: 0,
            },
            libc::timespec {
                tv_sec: mtime_secs,
                tv_nsec: 0,
            },
        ];
        unsafe {
            libc::utimensat(libc::AT_FDCWD, c_path.as_ptr(), times.as_ptr(), 0);
        }
    }
    #[cfg(not(unix))]
    {
        let _ = (dst, mtime_secs, mode);
    }
    Ok(())
}

/// Read file mtime as Unix seconds and permission mode bits.
pub fn read_meta_mtime_mode(meta: &std::fs::Metadata) -> (i64, u32) {
    let mtime_secs = meta
        .modified()
        .ok()
        .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0);

    #[cfg(unix)]
    let mode = {
        use std::os::unix::fs::PermissionsExt;
        meta.permissions().mode()
    };
    #[cfg(not(unix))]
    let mode = 0u32;

    (mtime_secs, mode)
}
