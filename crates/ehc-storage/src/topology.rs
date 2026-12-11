use std::path::Path;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StorageTopology {
    /// Source and destination reside on the same physical disk/volume -> sequential burst buffering.
    SamePhysicalDisk,
    /// Separate local drives -> decoupled reader/writer pools + OS fast paths.
    CrossDriveLocal,
    /// UNC / SMB network share -> batched directory prefetching.
    NetworkShareUnc,
}

/// Probe source and destination paths to determine optimal copy strategy.
pub fn probe_topology(src: &Path, dst: &Path) -> StorageTopology {
    if is_unc_path(src) || is_unc_path(dst) {
        return StorageTopology::NetworkShareUnc;
    }

    if same_device(src, dst) {
        StorageTopology::SamePhysicalDisk
    } else {
        StorageTopology::CrossDriveLocal
    }
}

fn is_unc_path(path: &Path) -> bool {
    let s = path.to_string_lossy();
    s.starts_with(r"\\") || s.starts_with("//")
}

#[cfg(unix)]
fn same_device(src: &Path, dst: &Path) -> bool {
    use std::os::unix::fs::MetadataExt;
    let src_dev = nearest_existing_meta(src).map(|m| m.dev());
    let dst_dev = nearest_existing_meta(dst).map(|m| m.dev());
    matches!((src_dev, dst_dev), (Some(a), Some(b)) if a == b)
}

#[cfg(windows)]
fn same_device(src: &Path, dst: &Path) -> bool {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::Storage::FileSystem::GetVolumePathNameW;

    fn volume_root(p: &Path) -> Option<Vec<u16>> {
        let existing = nearest_existing_path(p)?;
        let wide: Vec<u16> = existing
            .as_os_str()
            .encode_wide()
            .chain(std::iter::once(0))
            .collect();
        let mut out = vec![0u16; 512];
        let ok = unsafe { GetVolumePathNameW(wide.as_ptr(), out.as_mut_ptr(), out.len() as u32) };
        if ok != 0 {
            let len = out.iter().position(|&c| c == 0).unwrap_or(out.len());
            out.truncate(len);
            Some(out)
        } else {
            None
        }
    }

    matches!((volume_root(src), volume_root(dst)), (Some(a), Some(b)) if a == b)
}

#[cfg(not(any(unix, windows)))]
fn same_device(_src: &Path, _dst: &Path) -> bool {
    false
}

#[cfg(unix)]
fn nearest_existing_meta(path: &Path) -> Option<std::fs::Metadata> {
    let mut cur = Some(path);
    while let Some(p) = cur {
        if let Ok(m) = std::fs::metadata(p) {
            return Some(m);
        }
        cur = p.parent().filter(|parent| !parent.as_os_str().is_empty());
    }
    None
}

#[cfg(windows)]
fn nearest_existing_path(path: &Path) -> Option<std::path::PathBuf> {
    let mut cur = Some(path);
    while let Some(p) = cur {
        if p.exists() {
            return Some(p.to_path_buf());
        }
        cur = p.parent().filter(|parent| !parent.as_os_str().is_empty());
    }
    None
}
