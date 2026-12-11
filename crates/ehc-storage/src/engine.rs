use crate::checkpoint::CheckpointJournal;
use crate::fastpath::{
    apply_metadata, preallocate_file, read_meta_mtime_mode, try_copy_file_range,
};
use crate::index::FileEntry;
use crate::topology::{probe_topology, StorageTopology};
use crate::walker::{io_error_to_issue, scan_pair_streaming};
use crate::StorageError;
use chrono::Local;
use ehc_core::batch::BatchPair;
use ehc_core::manifest::{write_manifest, IssueReason, IssueRecord, IssueStatus};
use ehc_core::types::{
    ActiveTransfer, ClockInfo, CopyOptions, IssueCounts, IssueSummaryItem, NodeRole, OperatingMode,
    TelemetrySnapshot,
};
use ehc_governor::ResourceGovernor;
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, watch, Notify};

/// Bounded streaming queue size so the background scanner pauses automatically
/// when copy workers are busy, avoiding upfront metadata/listing I/O storms.
const STREAM_QUEUE_CAPACITY: usize = 2048;

#[derive(Debug, Clone)]
pub struct CopyReport {
    pub files_copied: u64,
    pub files_skipped_unchanged: u64,
    pub files_skipped_resumed: u64,
    pub bytes_copied: u64,
    pub issues: Vec<IssueRecord>,
    pub manifest_path: Option<PathBuf>,
    pub stopped: bool,
}

pub struct StandaloneEngine {
    governor: Arc<ResourceGovernor>,
    options: CopyOptions,
    state_dir: PathBuf,
    telemetry_tx: Option<watch::Sender<TelemetrySnapshot>>,
    stop_flag: Arc<AtomicBool>,
}

impl StandaloneEngine {
    pub fn new(
        governor: Arc<ResourceGovernor>,
        options: CopyOptions,
        state_dir: PathBuf,
        telemetry_tx: Option<watch::Sender<TelemetrySnapshot>>,
    ) -> Self {
        Self {
            governor,
            options,
            state_dir,
            telemetry_tx,
            stop_flag: Arc::new(AtomicBool::new(false)),
        }
    }

    pub fn with_stop_flag(mut self, stop_flag: Arc<AtomicBool>) -> Self {
        self.stop_flag = stop_flag;
        self
    }

    pub fn stop_flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.stop_flag)
    }

    pub async fn copy_single(&self, src: &Path, dst: &Path) -> Result<CopyReport, StorageError> {
        let pair = BatchPair {
            line_number: 1,
            src: src.to_string_lossy().to_string(),
            dst: dst.to_string_lossy().to_string(),
        };
        self.run_pairs(OperatingMode::Standalone, &[pair], Vec::new())
            .await
    }

    /// Execute copy pairs using a **streaming start-immediately pipeline**:
    /// a background scanner pushes discovered files into a bounded queue while copy workers
    /// start immediately and persist progress into `<state_dir>/checkpoint.redb` for `--resume`.
    pub async fn run_pairs(
        &self,
        mode: OperatingMode,
        pairs: &[BatchPair],
        initial_issues: Vec<IssueRecord>,
    ) -> Result<CopyReport, StorageError> {
        std::fs::create_dir_all(&self.state_dir)?;
        let checkpoint = Arc::new(CheckpointJournal::open(
            &self.state_dir,
            self.options.resume,
        )?);

        let topology = pairs
            .first()
            .map(|p| probe_topology(Path::new(&p.src), Path::new(&p.dst)))
            .unwrap_or(StorageTopology::CrossDriveLocal);

        let base_min_lanes = match topology {
            StorageTopology::SamePhysicalDisk => 2,
            StorageTopology::CrossDriveLocal => 4,
            StorageTopology::NetworkShareUnc => 8,
        };

        let discovered_files = Arc::new(AtomicU64::new(0));
        let discovered_folders = Arc::new(AtomicU64::new(0));
        let discovered_bytes = Arc::new(AtomicU64::new(0));
        let scanning = Arc::new(AtomicBool::new(true));
        let completed_bytes = Arc::new(AtomicU64::new(0));
        let completed_files = Arc::new(AtomicU64::new(0));
        let completed_dirs_set: Arc<Mutex<std::collections::HashSet<PathBuf>>> =
            Arc::new(Mutex::new(std::collections::HashSet::new()));
        let active_transfers: Arc<Mutex<Vec<ActiveTransfer>>> = Arc::new(Mutex::new(Vec::new()));
        let in_flight_small = Arc::new(AtomicUsize::new(0));
        let in_flight_large = Arc::new(AtomicUsize::new(0));
        let lane_notify = Arc::new(Notify::new());
        let skipped_unchanged = Arc::new(AtomicU64::new(0));
        let skipped_resumed = Arc::new(AtomicU64::new(0));
        let current_pair = Arc::new(AtomicU64::new(1));
        let issues_shared = Arc::new(Mutex::new(initial_issues));
        let start_time = Instant::now();

        // Spawn 4 Hz telemetry publisher if a watch sender was provided
        let telemetry_stop = Arc::new(AtomicBool::new(false));
        let telemetry_handle = self.telemetry_tx.as_ref().map(|tx| {
            let tx = tx.clone();
            let gov = Arc::clone(&self.governor);
            let df = Arc::clone(&discovered_files);
            let dfold = Arc::clone(&discovered_folders);
            let db = Arc::clone(&discovered_bytes);
            let sc = Arc::clone(&scanning);
            let cb = Arc::clone(&completed_bytes);
            let cf = Arc::clone(&completed_files);
            let cdirs = Arc::clone(&completed_dirs_set);
            let act_tr = Arc::clone(&active_transfers);
            let if_small = Arc::clone(&in_flight_small);
            let if_large = Arc::clone(&in_flight_large);
            let su = Arc::clone(&skipped_unchanged);
            let sr = Arc::clone(&skipped_resumed);
            let cp = Arc::clone(&current_pair);
            let iss = Arc::clone(&issues_shared);
            let stop = Arc::clone(&telemetry_stop);
            let opts_tel = self.options.clone();
            let pair_total = pairs.len().max(1) as u64;
            tokio::spawn(async move {
                let mut prev_bytes = 0u64;
                let mut prev_ts = Instant::now();
                let mut history = Vec::with_capacity(240);
                while !stop.load(Ordering::Relaxed) {
                    tokio::time::sleep(Duration::from_millis(250)).await;
                    let total_files = df.load(Ordering::Relaxed);
                    let total_folders = dfold.load(Ordering::Relaxed);
                    let total_bytes = db.load(Ordering::Relaxed);
                    let is_scanning = sc.load(Ordering::Relaxed);
                    let now_bytes = cb.load(Ordering::Relaxed);
                    let now_files = cf.load(Ordering::Relaxed);
                    let now_folders = (cdirs.lock().unwrap().len() as u64).min(total_folders);
                    let dt = prev_ts.elapsed().as_secs_f64().max(0.001);
                    let delta = now_bytes.saturating_sub(prev_bytes);
                    let speed_bps = (delta as f64 / dt) as u64;
                    prev_bytes = now_bytes;
                    prev_ts = Instant::now();

                    let bar_mbps = if speed_bps > 0 {
                        ((speed_bps as f64 / (1024.0 * 1024.0)).ceil() as u64).max(1)
                    } else {
                        0
                    };
                    if bar_mbps > 0 || !history.is_empty() {
                        history.push(bar_mbps);
                        if history.len() > 240 {
                            history.remove(0);
                        }
                    }

                    let elapsed = start_time.elapsed().as_secs_f64().max(0.001);
                    let files_per_sec = now_files as f64 / elapsed;
                    let eta_secs = if !is_scanning && speed_bps > 0 && total_bytes > now_bytes {
                        Some((total_bytes - now_bytes) / speed_bps)
                    } else {
                        None
                    };

                    let (counts, recent) = summarize_issues(&iss.lock().unwrap());
                    let active_list = act_tr.lock().unwrap().clone();
                    let now_clock = ClockInfo::now_local();
                    let snap = TelemetrySnapshot {
                        mode,
                        role: NodeRole::Standalone,
                        source_clock: now_clock,
                        target_clock: now_clock,
                        active_schedule: "default".to_string(),
                        total_bytes,
                        completed_bytes: now_bytes,
                        total_files,
                        completed_files: now_files,
                        total_folders,
                        completed_folders: now_folders,
                        skipped_unchanged_files: su.load(Ordering::Relaxed)
                            + sr.load(Ordering::Relaxed),
                        current_speed_bps: speed_bps,
                        speed_history_mbps: history.clone(),
                        files_per_sec,
                        raw_bytes_processed: now_bytes,
                        wire_bytes_processed: now_bytes,
                        raw_frames: 0,
                        compressed_frames: 0,
                        active_connections: 0,
                        active_transfers: active_list,
                        copy_options: opts_tel.clone(),
                        max_parallel_lanes: gov.target_parallel_lanes(base_min_lanes) as u32,
                        active_limits: gov.active_limits(),
                        ram_used_bytes: gov.slab_pool.in_use_bytes(),
                        cpu_percent: gov.cpu.max_cpu_percent(),
                        small_lane_workers: if_small.load(Ordering::Relaxed) as u32,
                        large_lane_workers: if_large.load(Ordering::Relaxed) as u32,
                        pair_current: cp.load(Ordering::Relaxed),
                        pair_total,
                        scanning: is_scanning,
                        paused: gov.is_paused(),
                        finished: false,
                        eta_secs,
                        issue_counts: counts,
                        recent_issues: recent,
                    };
                    let _ = tx.send(snap);
                }
            })
        });

        // Bounded streaming channel: scanner starts pushing immediately and pauses if workers fall behind
        let (tx, mut rx) = mpsc::channel::<FileEntry>(STREAM_QUEUE_CAPACITY);
        let pairs_owned = pairs.to_vec();
        let opts_scan = self.options.clone();
        let df_scan = Arc::clone(&discovered_files);
        let dfold_scan = Arc::clone(&discovered_folders);
        let db_scan = Arc::clone(&discovered_bytes);
        let sc_scan = Arc::clone(&scanning);
        let iss_scan = Arc::clone(&issues_shared);
        let stop_scan = Arc::clone(&self.stop_flag);

        let scanner_handle = tokio::task::spawn_blocking(move || {
            for (pair_idx, pair) in pairs_owned.iter().enumerate() {
                if stop_scan.load(Ordering::Relaxed) {
                    break;
                }
                scan_pair_streaming(
                    pair_idx,
                    Path::new(&pair.src),
                    Path::new(&pair.dst),
                    &opts_scan,
                    &tx,
                    &df_scan,
                    &dfold_scan,
                    &db_scan,
                    &iss_scan,
                    &stop_scan,
                );
            }
            sc_scan.store(false, Ordering::SeqCst);
        });

        let mut active_handles = Vec::new();

        while let Some(entry) = rx.recv().await {
            if self.stop_flag.load(Ordering::Relaxed) {
                break;
            }
            self.governor.wait_if_paused().await;
            if self.stop_flag.load(Ordering::Relaxed) {
                break;
            }

            // --resume: check persistent redb checkpoint journal before copying
            if self.options.resume {
                let src_s = entry.src_path.to_string_lossy();
                let dst_s = entry.dst_path.to_string_lossy();
                if checkpoint.is_completed(&src_s, &dst_s, entry.size, entry.mtime_secs) {
                    completed_bytes.fetch_add(entry.size, Ordering::Relaxed);
                    completed_files.fetch_add(1, Ordering::Relaxed);
                    skipped_resumed.fetch_add(1, Ordering::Relaxed);
                    continue;
                }
            }

            // Dynamic lane gate: scales live as user adjusts RAM/CPU limits in [l]
            loop {
                let total_in_flight = in_flight_small.load(Ordering::Relaxed)
                    + in_flight_large.load(Ordering::Relaxed);
                if total_in_flight < self.governor.target_parallel_lanes(base_min_lanes) {
                    break;
                }
                let notified = lane_notify.notified();
                let _ = tokio::time::timeout(Duration::from_millis(50), notified).await;
            }

            let is_small = entry.size < self.options.small_file_threshold;
            let lane_counter = if is_small {
                in_flight_small.fetch_add(1, Ordering::Relaxed);
                Arc::clone(&in_flight_small)
            } else {
                in_flight_large.fetch_add(1, Ordering::Relaxed);
                Arc::clone(&in_flight_large)
            };
            let notify = Arc::clone(&lane_notify);

            let gov = Arc::clone(&self.governor);
            let opts = self.options.clone();
            let cb = Arc::clone(&completed_bytes);
            let cf = Arc::clone(&completed_files);
            let cdirs = Arc::clone(&completed_dirs_set);
            let act_tr = Arc::clone(&active_transfers);
            let su = Arc::clone(&skipped_unchanged);
            let cp_pair = Arc::clone(&current_pair);
            let iss = Arc::clone(&issues_shared);
            let ckpt = Arc::clone(&checkpoint);
            let stop_w = Arc::clone(&self.stop_flag);

            active_handles.push(tokio::spawn(async move {
                cp_pair.store((entry.pair_index + 1) as u64, Ordering::Relaxed);
                let rel_key = entry.rel_path.clone();
                {
                    let mut list = act_tr.lock().unwrap();
                    if list.len() < 32 {
                        list.push(ActiveTransfer {
                            path: rel_key.clone(),
                            lane: if is_small {
                                "SMALL".to_string()
                            } else {
                                "LARGE".to_string()
                            },
                            codec: "RAW".to_string(),
                            completed_bytes: 0,
                            total_bytes: entry.size,
                            wire_bytes: 0,
                        });
                    }
                }
                let res = copy_one_entry(
                    &entry,
                    &opts,
                    &gov,
                    topology,
                    &stop_w,
                    &cb,
                    &act_tr,
                )
                .await;
                act_tr.lock().unwrap().retain(|t| t.path != rel_key);
                match res {
                    Ok(EntryOutcome::Copied(_bytes)) => {
                        if let Some(parent) = entry.dst_path.parent() {
                            cdirs.lock().unwrap().insert(parent.to_path_buf());
                        }
                        let _ = ckpt.mark_completed(
                            &entry.src_path.to_string_lossy(),
                            &entry.dst_path.to_string_lossy(),
                            entry.size,
                            entry.mtime_secs,
                        );
                        cf.fetch_add(1, Ordering::Relaxed);
                    }
                    Ok(EntryOutcome::SkippedUnchanged(bytes)) => {
                        let _ = ckpt.mark_completed(
                            &entry.src_path.to_string_lossy(),
                            &entry.dst_path.to_string_lossy(),
                            entry.size,
                            entry.mtime_secs,
                        );
                        cb.fetch_add(bytes, Ordering::Relaxed);
                        cf.fetch_add(1, Ordering::Relaxed);
                        su.fetch_add(1, Ordering::Relaxed);
                    }
                    Ok(EntryOutcome::Stopped) => {}
                    Err(issue) => {
                        iss.lock().unwrap().push(issue);
                    }
                }
                lane_counter.fetch_sub(1, Ordering::Relaxed);
                notify.notify_waiters();
            }));

            // Periodically reap finished task handles to keep memory O(concurrency)
            if active_handles.len() >= 64 {
                active_handles.retain(|h: &tokio::task::JoinHandle<()>| !h.is_finished());
            }
        }

        // Wait for all in-flight file copies and the scanner thread to shut down cleanly
        drop(rx);
        for h in active_handles {
            let _ = h.await;
        }
        let _ = scanner_handle.await;

        telemetry_stop.store(true, Ordering::Relaxed);
        if let Some(h) = telemetry_handle {
            let _ = h.await;
        }

        let stopped = self.stop_flag.load(Ordering::Relaxed);
        let final_issues = issues_shared.lock().unwrap().clone();
        let manifest_path = if !final_issues.is_empty() {
            let now = Local::now().fixed_offset();
            let name = format!("ehcopy-issues-{}.txt", now.format("%Y%m%d-%H%M"));
            let path = self.state_dir.join(name);
            write_manifest(&path, mode.as_str(), now, &final_issues)?;
            Some(path)
        } else {
            None
        };

        let bytes_copied = completed_bytes.load(Ordering::Relaxed);
        let files_copied = completed_files.load(Ordering::Relaxed);
        let files_skipped_unchanged = skipped_unchanged.load(Ordering::Relaxed);
        let files_skipped_resumed = skipped_resumed.load(Ordering::Relaxed);
        let total_files = discovered_files.load(Ordering::Relaxed);
        let total_folders = discovered_folders.load(Ordering::Relaxed);
        let total_bytes = discovered_bytes.load(Ordering::Relaxed);

        if let Some(tx) = &self.telemetry_tx {
            let (counts, recent) = summarize_issues(&final_issues);
            let now_clock = ClockInfo::now_local();
            let _ = tx.send(TelemetrySnapshot {
                mode,
                role: NodeRole::Standalone,
                source_clock: now_clock,
                target_clock: now_clock,
                active_schedule: "default".to_string(),
                total_bytes,
                completed_bytes: bytes_copied,
                total_files,
                completed_files: files_copied,
                total_folders,
                completed_folders: if stopped {
                    (completed_dirs_set.lock().unwrap().len() as u64).min(total_folders)
                } else {
                    total_folders
                },
                skipped_unchanged_files: files_skipped_unchanged + files_skipped_resumed,
                current_speed_bps: 0,
                speed_history_mbps: Vec::new(),
                files_per_sec: 0.0,
                raw_bytes_processed: bytes_copied,
                wire_bytes_processed: bytes_copied,
                raw_frames: 0,
                compressed_frames: 0,
                active_connections: 0,
                active_transfers: Vec::new(),
                copy_options: self.options.clone(),
                max_parallel_lanes: self.governor.target_parallel_lanes(base_min_lanes) as u32,
                active_limits: self.governor.active_limits(),
                ram_used_bytes: 0,
                cpu_percent: self.governor.cpu.max_cpu_percent(),
                small_lane_workers: 0,
                large_lane_workers: 0,
                pair_current: pairs.len().max(1) as u64,
                pair_total: pairs.len().max(1) as u64,
                scanning: false,
                paused: false,
                finished: true,
                eta_secs: Some(0),
                issue_counts: counts,
                recent_issues: recent,
            });
        }

        Ok(CopyReport {
            files_copied,
            files_skipped_unchanged,
            files_skipped_resumed,
            bytes_copied,
            issues: final_issues,
            manifest_path,
            stopped,
        })
    }
}

enum EntryOutcome {
    Copied(u64),
    SkippedUnchanged(u64),
    Stopped,
}

#[allow(clippy::too_many_arguments)]
async fn copy_one_entry(
    entry: &FileEntry,
    options: &CopyOptions,
    governor: &Arc<ResourceGovernor>,
    topology: StorageTopology,
    stop_flag: &AtomicBool,
    completed_bytes: &AtomicU64,
    active_transfers: &Mutex<Vec<ActiveTransfer>>,
) -> Result<EntryOutcome, IssueRecord> {
    if stop_flag.load(Ordering::Relaxed) {
        return Ok(EntryOutcome::Stopped);
    }

    if let Some(parent) = entry.dst_path.parent() {
        if !parent.as_os_str().is_empty() {
            if let Err(e) = std::fs::create_dir_all(parent) {
                return Err(io_error_to_issue(&e, &entry.src_path, &entry.dst_path));
            }
        }
    }

    // --sync: skip unchanged files
    if options.sync {
        if let Ok(dst_meta) = std::fs::metadata(&entry.dst_path) {
            let (dst_mtime, _) = read_meta_mtime_mode(&dst_meta);
            if dst_meta.len() == entry.size && dst_mtime == entry.mtime_secs {
                if !options.verify {
                    return Ok(EntryOutcome::SkippedUnchanged(entry.size));
                }
                let src_p = entry.src_path.clone();
                let dst_p = entry.dst_path.clone();
                let same_hash = governor
                    .cpu
                    .spawn_async(move || {
                        let h1 = hash_file_blake3(&src_p).ok()?;
                        let h2 = hash_file_blake3(&dst_p).ok()?;
                        Some(h1 == h2)
                    })
                    .await
                    .unwrap_or(false);
                if same_hash {
                    return Ok(EntryOutcome::SkippedUnchanged(entry.size));
                }
            }
        }
    }

    // Check OS fast path when cross-drive, unlimited bandwidth, and no verification needed
    let can_use_fastpath = topology == StorageTopology::CrossDriveLocal
        && !options.verify
        && governor.bandwidth.rate_bps().is_none()
        && entry.size >= options.small_file_threshold;

    if can_use_fastpath {
        let src_p = entry.src_path.clone();
        let dst_p = entry.dst_path.clone();
        let size = entry.size;
        let fast_res = tokio::task::spawn_blocking(move || -> Option<std::io::Result<u64>> {
            let src_file = match File::open(&src_p) {
                Ok(f) => f,
                Err(e) => return Some(Err(e)),
            };
            let dst_file = match OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .open(&dst_p)
            {
                Ok(f) => f,
                Err(e) => return Some(Err(e)),
            };
            let _ = preallocate_file(&dst_file, size);
            try_copy_file_range(&src_file, &dst_file, size)
        })
        .await
        .ok()
        .flatten();

        if let Some(Ok(copied)) = fast_res {
            completed_bytes.fetch_add(copied, Ordering::Relaxed);
            if let Some(tr) = active_transfers
                .lock()
                .unwrap()
                .iter_mut()
                .find(|t| t.path == entry.rel_path)
            {
                tr.completed_bytes = copied;
            }
            if options.preserve_meta {
                let _ = apply_metadata(&entry.dst_path, entry.mtime_secs, entry.mode);
            }
            return Ok(EntryOutcome::Copied(copied));
        }
    }

    // Slab-pooled copy with bandwidth pacing & optional BLAKE3 verification
    let mut slab = governor.slab_pool.acquire().await;
    let src_p = entry.src_path.clone();
    let dst_p = entry.dst_path.clone();
    let expected_size = entry.size;
    let expected_mtime = entry.mtime_secs;
    let verify = options.verify;
    let preserve_meta = options.preserve_meta;
    let mode = entry.mode;

    let mut offset = 0u64;
    let mut src_hasher = if verify {
        Some(blake3::Hasher::new())
    } else {
        None
    };

    {
        let dst_create = dst_p.clone();
        let init_res = tokio::task::spawn_blocking(move || -> std::io::Result<()> {
            let f = OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .open(&dst_create)?;
            preallocate_file(&f, expected_size)?;
            Ok(())
        })
        .await
        .map_err(|e| IssueRecord {
            status: IssueStatus::Retry,
            reason: IssueReason::IoError,
            action: format!("Join error: {}", e),
            src: entry.src_path.to_string_lossy().to_string(),
            dst: entry.dst_path.to_string_lossy().to_string(),
        })?;
        if let Err(e) = init_res {
            return Err(io_error_to_issue(&e, &entry.src_path, &entry.dst_path));
        }
    }

    let chunk_cap = slab.len().min(options.chunk_size.max(4096));
    let mut copied_total = 0u64;

    loop {
        if stop_flag.load(Ordering::Relaxed) {
            return Ok(EntryOutcome::Stopped);
        }
        governor.wait_if_paused().await;
        let src_read_p = src_p.clone();
        let dst_write_p = dst_p.clone();
        let cur_offset = offset;
        let mut chunk_buf =
            vec![0u8; chunk_cap.min((expected_size.saturating_sub(offset) as usize).max(4096))];

        let io_res = tokio::task::spawn_blocking(move || -> std::io::Result<(usize, Vec<u8>)> {
            let mut src_f = File::open(&src_read_p)?;
            src_f.seek(SeekFrom::Start(cur_offset))?;
            let n = src_f.read(&mut chunk_buf)?;
            if n > 0 {
                let mut dst_f = OpenOptions::new().write(true).open(&dst_write_p)?;
                dst_f.seek(SeekFrom::Start(cur_offset))?;
                dst_f.write_all(&chunk_buf[..n])?;
            }
            chunk_buf.truncate(n);
            Ok((n, chunk_buf))
        })
        .await
        .map_err(|e| IssueRecord {
            status: IssueStatus::Retry,
            reason: IssueReason::IoError,
            action: format!("Join error: {}", e),
            src: entry.src_path.to_string_lossy().to_string(),
            dst: entry.dst_path.to_string_lossy().to_string(),
        })?;

        let (n, data) = match io_res {
            Ok(v) => v,
            Err(e) => return Err(io_error_to_issue(&e, &entry.src_path, &entry.dst_path)),
        };

        if n == 0 {
            break;
        }

        slab[..n].copy_from_slice(&data);
        if let Some(ref mut hasher) = src_hasher {
            let to_hash = data;
            let mut h = std::mem::replace(hasher, blake3::Hasher::new());
            *hasher = governor
                .cpu
                .spawn_async(move || {
                    h.update(&to_hash);
                    h
                })
                .await;
        }

        governor.bandwidth.acquire(n as u64).await;
        offset += n as u64;
        copied_total += n as u64;
        completed_bytes.fetch_add(n as u64, Ordering::Relaxed);
        if let Some(tr) = active_transfers
            .lock()
            .unwrap()
            .iter_mut()
            .find(|t| t.path == entry.rel_path)
        {
            tr.completed_bytes = offset;
        }
    }

    drop(slab);

    if let Ok(after_meta) = std::fs::metadata(&entry.src_path) {
        let (after_mtime, _) = read_meta_mtime_mode(&after_meta);
        if after_meta.len() != expected_size || after_mtime != expected_mtime {
            return Err(IssueRecord {
                status: IssueStatus::Retry,
                reason: IssueReason::ChangedDuringRead,
                action: "Retry when writes settle".to_string(),
                src: entry.src_path.to_string_lossy().to_string(),
                dst: entry.dst_path.to_string_lossy().to_string(),
            });
        }
    }

    if let Some(hasher) = src_hasher {
        let expected_hash = *hasher.finalize().as_bytes();
        let verify_dst = entry.dst_path.clone();
        let actual_hash = governor
            .cpu
            .spawn_async(move || hash_file_blake3(&verify_dst))
            .await
            .map_err(|e| io_error_to_issue(&e, &entry.src_path, &entry.dst_path))?;

        if actual_hash != expected_hash {
            return Err(IssueRecord {
                status: IssueStatus::Retry,
                reason: IssueReason::VerificationFailed,
                action: "BLAKE3 mismatch; retry copy".to_string(),
                src: entry.src_path.to_string_lossy().to_string(),
                dst: entry.dst_path.to_string_lossy().to_string(),
            });
        }
    }

    if preserve_meta {
        let _ = apply_metadata(&entry.dst_path, expected_mtime, mode);
    }

    Ok(EntryOutcome::Copied(copied_total))
}

pub fn hash_file_blake3(path: &Path) -> std::io::Result<[u8; 32]> {
    let mut f = File::open(path)?;
    let mut hasher = blake3::Hasher::new();
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = f.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(*hasher.finalize().as_bytes())
}

fn summarize_issues(issues: &[IssueRecord]) -> (IssueCounts, Vec<IssueSummaryItem>) {
    let mut counts = IssueCounts::default();
    for i in issues {
        match i.status {
            IssueStatus::Retry => counts.retry += 1,
            IssueStatus::Manual => counts.manual += 1,
            IssueStatus::Skipped => counts.skipped += 1,
        }
    }
    let recent = issues
        .iter()
        .rev()
        .take(10)
        .map(|i| IssueSummaryItem {
            status: i.status.as_str().to_string(),
            reason: i.reason.as_str().to_string(),
            src: i.src.clone(),
            dst: i.dst.clone(),
        })
        .collect();
    (counts, recent)
}

#[cfg(test)]
mod tests {
    use super::*;
    use ehc_core::batch::parse_batch_str;
    use ehc_core::manifest::parse_manifest_file;
    use ehc_core::types::ResourceLimits;

    #[tokio::test]
    async fn test_milestone2_standalone_batch_streaming_and_manifest_reingest() {
        let tmp = tempfile::tempdir().unwrap();
        let src_dir = tmp.path().join("src_tree");
        let dst_dir = tmp.path().join("dst_tree");
        let state_dir = tmp.path().join("state");
        std::fs::create_dir_all(&src_dir).unwrap();

        for i in 0..200 {
            let sub = src_dir.join(format!("sub_{}", i % 10));
            std::fs::create_dir_all(&sub).unwrap();
            std::fs::write(
                sub.join(format!("small_{}.txt", i)),
                format!("file content {}", i),
            )
            .unwrap();
        }
        let comp_path = src_dir.join("logs.txt");
        std::fs::write(&comp_path, b"eh.Copy log entry line\n".repeat(100_000)).unwrap();

        let incomp_path = src_dir.join("random.bin");
        let mut x: u64 = 0x1234_5678_9ABC_DEF0;
        let rand_data: Vec<u8> = (0..2 * 1024 * 1024)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                (x & 0xFF) as u8
            })
            .collect();
        std::fs::write(&incomp_path, &rand_data).unwrap();

        let spaced_src = tmp.path().join("folder with spaces");
        let spaced_dst = tmp.path().join("target with spaces");
        std::fs::create_dir_all(&spaced_src).unwrap();
        std::fs::write(spaced_src.join("hello.txt"), b"spaced hello").unwrap();

        let missing_src = tmp.path().join("does_not_exist.lock");
        let missing_dst = tmp.path().join("missing_out.lock");

        let batch_text = format!(
            "# Batch test\n\"{}\" \"{}\"\n{} {}\n{} {}\n",
            spaced_src.display(),
            spaced_dst.display(),
            src_dir.display(),
            dst_dir.display(),
            missing_src.display(),
            missing_dst.display(),
        );
        let parsed = parse_batch_str(&batch_text);
        assert_eq!(parsed.pairs.len(), 3);

        let gov = ResourceGovernor::new(
            ResourceLimits {
                max_speed_bps: None,
                max_ram_bytes: 32 * 1024 * 1024,
                max_cpu_percent: 80,
            },
            None,
            1024 * 1024,
        );
        let opts = CopyOptions {
            verify: true,
            sync: false,
            preserve_meta: true,
            ..CopyOptions::default()
        };
        let engine = StandaloneEngine::new(gov.clone(), opts.clone(), state_dir.clone(), None);
        let report = engine
            .run_pairs(OperatingMode::Batch, &parsed.pairs, parsed.issues)
            .await
            .unwrap();

        assert!(!report.stopped);
        assert_eq!(report.files_copied, 203);
        assert_eq!(report.issues.len(), 1);
        let manifest_path = report.manifest_path.expect("expected manifest file");

        assert_eq!(
            hash_file_blake3(&comp_path).unwrap(),
            hash_file_blake3(&dst_dir.join("logs.txt")).unwrap()
        );
        assert_eq!(
            hash_file_blake3(&incomp_path).unwrap(),
            hash_file_blake3(&dst_dir.join("random.bin")).unwrap()
        );
        assert_eq!(
            std::fs::read(spaced_dst.join("hello.txt")).unwrap(),
            b"spaced hello"
        );

        std::fs::write(&missing_src, b"now unlocked").unwrap();
        let parsed_manifest = parse_manifest_file(&manifest_path).unwrap();
        assert_eq!(parsed_manifest.records.len(), 1);
        let retry_pairs: Vec<BatchPair> = parsed_manifest
            .records
            .into_iter()
            .enumerate()
            .map(|(i, r)| BatchPair {
                line_number: i + 1,
                src: r.src,
                dst: r.dst,
            })
            .collect();
        let retry_report = engine
            .run_pairs(OperatingMode::Manifest, &retry_pairs, Vec::new())
            .await
            .unwrap();
        assert!(retry_report.issues.is_empty());
        assert_eq!(std::fs::read(&missing_dst).unwrap(), b"now unlocked");
    }

    #[tokio::test]
    async fn test_stop_and_resume_later_with_checkpoint() {
        let tmp = tempfile::tempdir().unwrap();
        let src_dir = tmp.path().join("src");
        let dst_dir = tmp.path().join("dst");
        let state_dir = tmp.path().join("state");
        std::fs::create_dir_all(&src_dir).unwrap();

        // Create 40 files (~32 KiB each)
        for i in 0..40 {
            std::fs::write(
                src_dir.join(format!("item_{:02}.dat", i)),
                vec![(i as u8).wrapping_add(1); 32 * 1024],
            )
            .unwrap();
        }

        // Pace bandwidth briefly so we can cleanly trigger stop mid-run
        let gov = ResourceGovernor::new(
            ResourceLimits {
                max_speed_bps: Some(2 * 1024 * 1024),
                max_ram_bytes: 16 * 1024 * 1024,
                max_cpu_percent: 80,
            },
            None,
            256 * 1024,
        );
        let stop_flag = Arc::new(AtomicBool::new(false));
        let stop_trigger = Arc::clone(&stop_flag);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(120)).await;
            stop_trigger.store(true, Ordering::SeqCst);
        });

        let opts1 = CopyOptions {
            verify: true,
            resume: false,
            ..CopyOptions::default()
        };
        let engine1 = StandaloneEngine::new(gov.clone(), opts1, state_dir.clone(), None)
            .with_stop_flag(stop_flag);
        let rep1 = engine1.copy_single(&src_dir, &dst_dir).await.unwrap();
        assert!(rep1.stopped, "expected first run to stop cleanly");
        assert!(
            rep1.files_copied > 0,
            "expected partial progress before stop"
        );
        assert!(
            rep1.files_copied < 40,
            "expected incomplete run before stop"
        );

        // Now resume with unlimited speed and --resume!
        gov.bandwidth.set_rate_bps(None);
        let opts2 = CopyOptions {
            verify: true,
            resume: true,
            ..CopyOptions::default()
        };
        let engine2 = StandaloneEngine::new(gov, opts2, state_dir, None);
        let rep2 = engine2.copy_single(&src_dir, &dst_dir).await.unwrap();
        assert!(!rep2.stopped);
        assert_eq!(rep2.files_copied, 40);
        assert!(
            rep2.files_skipped_resumed >= rep1.files_copied,
            "expected previously completed files ({}) to be skipped on resume (got {})",
            rep1.files_copied,
            rep2.files_skipped_resumed
        );

        // Verify all 40 files match byte-for-byte
        for i in 0..40 {
            let name = format!("item_{:02}.dat", i);
            assert_eq!(
                hash_file_blake3(&src_dir.join(&name)).unwrap(),
                hash_file_blake3(&dst_dir.join(&name)).unwrap()
            );
        }
    }
}
