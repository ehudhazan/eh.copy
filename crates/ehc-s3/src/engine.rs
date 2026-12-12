//! Streaming start-immediately S3 upload engine with multipart uploads,
//! checkpoint resume, unified resource governor, and 4 Hz telemetry.

use crate::client::S3Client;
use crate::S3Error;
use chrono::Local;
use ehc_core::batch::BatchPair;
use ehc_core::manifest::{write_manifest, IssueReason, IssueRecord, IssueStatus};
use ehc_core::types::{
    ActiveTransfer, ClockInfo, CopyOptions, IssueCounts, IssueSummaryItem, NodeRole, OperatingMode,
    S3Target, TelemetrySnapshot,
};
use ehc_governor::ResourceGovernor;
use ehc_storage::checkpoint::CheckpointJournal;
use ehc_storage::index::FileEntry;
use ehc_storage::walker::scan_pair_streaming;
use std::fs::File;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, watch, Notify};

const STREAM_QUEUE_CAPACITY: usize = 2048;

#[derive(Debug, Clone)]
pub struct S3CopyReport {
    pub files_uploaded: u64,
    pub files_skipped_unchanged: u64,
    pub files_skipped_resumed: u64,
    pub bytes_uploaded: u64,
    pub issues: Vec<IssueRecord>,
    pub manifest_path: Option<PathBuf>,
    pub stopped: bool,
}

pub struct S3UploadEngine {
    client: Arc<S3Client>,
    governor: Arc<ResourceGovernor>,
    options: CopyOptions,
    state_dir: PathBuf,
    telemetry_tx: Option<watch::Sender<TelemetrySnapshot>>,
    stop_flag: Arc<AtomicBool>,
}

impl S3UploadEngine {
    pub fn new(
        client: S3Client,
        governor: Arc<ResourceGovernor>,
        options: CopyOptions,
        state_dir: PathBuf,
        telemetry_tx: Option<watch::Sender<TelemetrySnapshot>>,
    ) -> Self {
        Self {
            client: Arc::new(client),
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

    pub async fn copy_single(&self, src: &Path, dst_s3_uri: &str) -> Result<S3CopyReport, S3Error> {
        let pair = BatchPair {
            line_number: 1,
            src: src.to_string_lossy().to_string(),
            dst: dst_s3_uri.to_string(),
        };
        self.run_pairs(OperatingMode::S3, &[pair], Vec::new()).await
    }

    pub async fn run_pairs(
        &self,
        mode: OperatingMode,
        pairs: &[BatchPair],
        initial_issues: Vec<IssueRecord>,
    ) -> Result<S3CopyReport, S3Error> {
        std::fs::create_dir_all(&self.state_dir)?;
        let checkpoint = Arc::new(CheckpointJournal::open(
            &self.state_dir,
            self.options.resume,
        )?);

        // Pre-parse all S3 targets and record whether each source is a single file or directory
        let mut parsed_targets: Vec<(S3Target, bool)> = Vec::with_capacity(pairs.len());
        for pair in pairs {
            let target = S3Target::parse(&pair.dst)?;
            let src_is_file = std::fs::metadata(&pair.src)
                .map(|m| m.is_file())
                .unwrap_or(false);
            parsed_targets.push((target, src_is_file));
        }
        let parsed_targets = Arc::new(parsed_targets);

        let base_min_lanes = 4usize;

        let discovered_files = Arc::new(AtomicU64::new(0));
        let discovered_folders = Arc::new(AtomicU64::new(0));
        let discovered_bytes = Arc::new(AtomicU64::new(0));
        let scanning = Arc::new(AtomicBool::new(true));
        let completed_bytes = Arc::new(AtomicU64::new(0));
        let completed_files = Arc::new(AtomicU64::new(0));
        let uploaded_files = Arc::new(AtomicU64::new(0));
        let skipped_unchanged = Arc::new(AtomicU64::new(0));
        let skipped_resumed = Arc::new(AtomicU64::new(0));
        let active_transfers: Arc<Mutex<Vec<ActiveTransfer>>> = Arc::new(Mutex::new(Vec::new()));
        let in_flight_small = Arc::new(AtomicUsize::new(0));
        let in_flight_large = Arc::new(AtomicUsize::new(0));
        let lane_notify = Arc::new(Notify::new());
        let current_pair = Arc::new(AtomicU64::new(1));
        let issues_shared = Arc::new(Mutex::new(initial_issues));
        let start_time = Instant::now();

        // 4 Hz telemetry publisher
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
                        role: NodeRole::S3,
                        source_clock: now_clock,
                        target_clock: now_clock,
                        active_schedule: "default".to_string(),
                        total_bytes,
                        completed_bytes: now_bytes,
                        total_files,
                        completed_files: now_files,
                        total_folders,
                        completed_folders: total_folders,
                        skipped_unchanged_files: su.load(Ordering::Relaxed)
                            + sr.load(Ordering::Relaxed),
                        current_speed_bps: speed_bps,
                        speed_history_mbps: history.clone(),
                        files_per_sec,
                        raw_bytes_processed: now_bytes,
                        wire_bytes_processed: now_bytes,
                        raw_frames: 0,
                        compressed_frames: 0,
                        active_connections: (if_small.load(Ordering::Relaxed)
                            + if_large.load(Ordering::Relaxed))
                            as u64,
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

        // Bounded streaming scanner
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

            let (target, src_is_file) = &parsed_targets[entry.pair_index];
            let object_key = if *src_is_file {
                target.object_key_for_single_file(&entry.rel_path)
            } else {
                target.object_key_for_dir_entry(&entry.rel_path)
            };
            let dst_uri = target.uri_for_key(&object_key);

            // --resume: check persistent redb checkpoint journal
            if self.options.resume {
                let src_s = entry.src_path.to_string_lossy();
                if checkpoint.is_completed(&src_s, &dst_uri, entry.size, entry.mtime_secs) {
                    completed_bytes.fetch_add(entry.size, Ordering::Relaxed);
                    completed_files.fetch_add(1, Ordering::Relaxed);
                    skipped_resumed.fetch_add(1, Ordering::Relaxed);
                    continue;
                }
            }

            // Dynamic lane gate scaled from live RAM/CPU limits
            loop {
                let total_in_flight = in_flight_small.load(Ordering::Relaxed)
                    + in_flight_large.load(Ordering::Relaxed);
                if total_in_flight < self.governor.target_parallel_lanes(base_min_lanes) {
                    break;
                }
                let notified = lane_notify.notified();
                let _ = tokio::time::timeout(Duration::from_millis(50), notified).await;
            }

            let is_small = entry.size <= self.client.config.part_size as u64;
            let lane_counter = if is_small {
                in_flight_small.fetch_add(1, Ordering::Relaxed);
                Arc::clone(&in_flight_small)
            } else {
                in_flight_large.fetch_add(1, Ordering::Relaxed);
                Arc::clone(&in_flight_large)
            };
            let notify = Arc::clone(&lane_notify);

            let client = Arc::clone(&self.client);
            let gov = Arc::clone(&self.governor);
            let opts = self.options.clone();
            let bucket = target.bucket.clone();
            let cb = Arc::clone(&completed_bytes);
            let cf = Arc::clone(&completed_files);
            let uf = Arc::clone(&uploaded_files);
            let su = Arc::clone(&skipped_unchanged);
            let act_tr = Arc::clone(&active_transfers);
            let cp_pair = Arc::clone(&current_pair);
            let iss = Arc::clone(&issues_shared);
            let ckpt = Arc::clone(&checkpoint);
            let stop_w = Arc::clone(&self.stop_flag);

            active_handles.push(tokio::spawn(async move {
                cp_pair.store((entry.pair_index + 1) as u64, Ordering::Relaxed);
                let display_key = object_key.clone();
                {
                    let mut list = act_tr.lock().unwrap();
                    if list.len() < 32 {
                        list.push(ActiveTransfer {
                            path: display_key.clone(),
                            lane: if is_small {
                                "PUT".to_string()
                            } else {
                                "MPU".to_string()
                            },
                            codec: "S3".to_string(),
                            completed_bytes: 0,
                            total_bytes: entry.size,
                            wire_bytes: 0,
                        });
                    }
                }

                let res = upload_one_file(
                    &client,
                    &gov,
                    &opts,
                    &entry,
                    &bucket,
                    &object_key,
                    &cb,
                    &act_tr,
                    &display_key,
                    &stop_w,
                )
                .await;

                {
                    let mut list = act_tr.lock().unwrap();
                    list.retain(|t| t.path != display_key);
                }

                match res {
                    Ok(UploadOutcome::Uploaded) => {
                        cf.fetch_add(1, Ordering::Relaxed);
                        uf.fetch_add(1, Ordering::Relaxed);
                        let src_s = entry.src_path.to_string_lossy();
                        let _ = ckpt.mark_completed(&src_s, &dst_uri, entry.size, entry.mtime_secs);
                    }
                    Ok(UploadOutcome::SkippedUnchanged) => {
                        cb.fetch_add(entry.size, Ordering::Relaxed);
                        cf.fetch_add(1, Ordering::Relaxed);
                        su.fetch_add(1, Ordering::Relaxed);
                        let src_s = entry.src_path.to_string_lossy();
                        let _ = ckpt.mark_completed(&src_s, &dst_uri, entry.size, entry.mtime_secs);
                    }
                    Ok(UploadOutcome::Stopped) => {}
                    Err(e) => {
                        iss.lock()
                            .unwrap()
                            .push(s3_error_to_issue(&e, &entry.src_path, &dst_uri));
                    }
                }

                lane_counter.fetch_sub(1, Ordering::Relaxed);
                notify.notify_one();
            }));
        }

        for h in active_handles {
            let _ = h.await;
        }
        let _ = scanner_handle.await;

        telemetry_stop.store(true, Ordering::SeqCst);
        if let Some(h) = telemetry_handle {
            let _ = h.await;
        }

        let stopped = self.stop_flag.load(Ordering::Relaxed);
        let issues = issues_shared.lock().unwrap().clone();
        let manifest_path = if !issues.is_empty() {
            let now_dt = Local::now();
            let ts = now_dt.format("%Y%m%d-%H%M%S");
            let mp = self.state_dir.join(format!("ehcopy-issues-{}.txt", ts));
            let _ = write_manifest(&mp, mode.as_str(), now_dt.fixed_offset(), &issues);
            Some(mp)
        } else {
            None
        };

        // Emit final telemetry snapshot
        if let Some(ref tx) = self.telemetry_tx {
            let (counts, recent) = summarize_issues(&issues);
            let now_bytes = completed_bytes.load(Ordering::Relaxed);
            let now_files = completed_files.load(Ordering::Relaxed);
            let total_files = discovered_files.load(Ordering::Relaxed);
            let total_folders = discovered_folders.load(Ordering::Relaxed);
            let total_bytes = discovered_bytes.load(Ordering::Relaxed);
            let now_clock = ClockInfo::now_local();
            let _ = tx.send(TelemetrySnapshot {
                mode,
                role: NodeRole::S3,
                source_clock: now_clock,
                target_clock: now_clock,
                active_schedule: "default".to_string(),
                total_bytes,
                completed_bytes: now_bytes,
                total_files,
                completed_files: now_files,
                total_folders,
                completed_folders: total_folders,
                skipped_unchanged_files: skipped_unchanged.load(Ordering::Relaxed)
                    + skipped_resumed.load(Ordering::Relaxed),
                current_speed_bps: 0,
                speed_history_mbps: Vec::new(),
                files_per_sec: now_files as f64 / start_time.elapsed().as_secs_f64().max(0.001),
                raw_bytes_processed: now_bytes,
                wire_bytes_processed: now_bytes,
                raw_frames: 0,
                compressed_frames: 0,
                active_connections: 0,
                active_transfers: Vec::new(),
                copy_options: self.options.clone(),
                max_parallel_lanes: self.governor.target_parallel_lanes(base_min_lanes) as u32,
                active_limits: self.governor.active_limits(),
                ram_used_bytes: self.governor.slab_pool.in_use_bytes(),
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

        Ok(S3CopyReport {
            files_uploaded: uploaded_files.load(Ordering::Relaxed),
            files_skipped_unchanged: skipped_unchanged.load(Ordering::Relaxed),
            files_skipped_resumed: skipped_resumed.load(Ordering::Relaxed),
            bytes_uploaded: completed_bytes.load(Ordering::Relaxed),
            issues,
            manifest_path,
            stopped,
        })
    }
}

enum UploadOutcome {
    Uploaded,
    SkippedUnchanged,
    Stopped,
}

#[allow(clippy::too_many_arguments)]
async fn upload_one_file(
    client: &S3Client,
    gov: &ResourceGovernor,
    opts: &CopyOptions,
    entry: &FileEntry,
    bucket: &str,
    object_key: &str,
    completed_bytes: &AtomicU64,
    active_transfers: &Mutex<Vec<ActiveTransfer>>,
    display_key: &str,
    stop_flag: &AtomicBool,
) -> Result<UploadOutcome, S3Error> {
    if stop_flag.load(Ordering::Relaxed) {
        return Ok(UploadOutcome::Stopped);
    }

    // Optional local BLAKE3 hash (computed when --verify is enabled)
    let mut local_blake3_hex: Option<String> = None;

    // --sync: check HEAD on S3 to skip unchanged objects
    if opts.sync {
        if let Some(head) = client.head_object(bucket, object_key).await? {
            let size_ok = head.content_length == entry.size;
            let mtime_ok = match head.meta_mtime_secs {
                Some(remote_mtime) => remote_mtime == entry.mtime_secs,
                None => true,
            };
            if size_ok && mtime_ok {
                if opts.verify {
                    let hash = compute_file_blake3_hex(&entry.src_path).await?;
                    let hash_ok = head.meta_blake3.as_deref() == Some(hash.as_str());
                    if hash_ok {
                        return Ok(UploadOutcome::SkippedUnchanged);
                    }
                    local_blake3_hex = Some(hash);
                } else {
                    return Ok(UploadOutcome::SkippedUnchanged);
                }
            }
        }
    }

    if opts.verify && local_blake3_hex.is_none() {
        local_blake3_hex = Some(compute_file_blake3_hex(&entry.src_path).await?);
    }

    // Build S3 object metadata / storage class headers
    let mut extra_headers: Vec<(String, String)> = Vec::new();
    if opts.preserve_meta {
        extra_headers.push((
            "x-amz-meta-mtime".to_string(),
            entry.mtime_secs.to_string(),
        ));
        if entry.mode != 0 {
            extra_headers.push(("x-amz-meta-mode".to_string(), format!("{:o}", entry.mode)));
        }
    }
    if let Some(ref b3) = local_blake3_hex {
        extra_headers.push(("x-amz-meta-ehcopy-blake3".to_string(), b3.clone()));
    }
    if let Some(ref sc) = client.config.storage_class {
        extra_headers.push(("x-amz-storage-class".to_string(), sc.clone()));
    }

    let part_size = client.config.part_size;

    // Single-shot PUT for files <= part_size
    if entry.size <= part_size as u64 {
        gov.wait_if_paused().await;
        if stop_flag.load(Ordering::Relaxed) {
            return Ok(UploadOutcome::Stopped);
        }

        let _slab = gov.slab_pool.acquire().await;
        let src_path = entry.src_path.clone();
        let data = tokio::task::spawn_blocking(move || std::fs::read(&src_path))
            .await
            .map_err(|e| S3Error::Io(std::io::Error::other(e.to_string())))??;

        let len = data.len() as u64;
        if len > 0 {
            gov.bandwidth.acquire(len).await;
        }
        client
            .put_object(bucket, object_key, data, &extra_headers)
            .await?;

        completed_bytes.fetch_add(len, Ordering::Relaxed);
        update_active_progress(active_transfers, display_key, len);
        return Ok(UploadOutcome::Uploaded);
    }

    // Multipart upload for files > part_size
    let upload_id = client
        .create_multipart_upload(bucket, object_key, &extra_headers)
        .await?;

    let mut file = File::open(&entry.src_path)?;
    let mut parts: Vec<(u32, String)> = Vec::new();
    let mut part_number: u32 = 1;
    let mut uploaded_so_far: u64 = 0;

    loop {
        if stop_flag.load(Ordering::Relaxed) {
            let _ = client
                .abort_multipart_upload(bucket, object_key, &upload_id)
                .await;
            return Ok(UploadOutcome::Stopped);
        }
        gov.wait_if_paused().await;

        let _slab = gov.slab_pool.acquire().await;
        let mut buf = vec![0u8; part_size];
        let n = read_full_chunk(&mut file, &mut buf)?;
        if n == 0 {
            break;
        }
        buf.truncate(n);

        gov.bandwidth.acquire(n as u64).await;
        match client
            .upload_part(bucket, object_key, &upload_id, part_number, buf)
            .await
        {
            Ok(etag) => {
                parts.push((part_number, etag));
                part_number += 1;
                uploaded_so_far += n as u64;
                completed_bytes.fetch_add(n as u64, Ordering::Relaxed);
                update_active_progress(active_transfers, display_key, uploaded_so_far);
            }
            Err(e) => {
                let _ = client
                    .abort_multipart_upload(bucket, object_key, &upload_id)
                    .await;
                return Err(e);
            }
        }
    }

    if let Err(e) = client
        .complete_multipart_upload(bucket, object_key, &upload_id, &parts)
        .await
    {
        let _ = client
            .abort_multipart_upload(bucket, object_key, &upload_id)
            .await;
        return Err(e);
    }

    Ok(UploadOutcome::Uploaded)
}

fn read_full_chunk(file: &mut File, buf: &mut [u8]) -> Result<usize, std::io::Error> {
    let mut total = 0;
    while total < buf.len() {
        let n = file.read(&mut buf[total..])?;
        if n == 0 {
            break;
        }
        total += n;
    }
    Ok(total)
}

async fn compute_file_blake3_hex(path: &Path) -> Result<String, S3Error> {
    let p = path.to_path_buf();
    let hex = tokio::task::spawn_blocking(move || -> Result<String, std::io::Error> {
        let mut f = File::open(&p)?;
        let mut hasher = blake3::Hasher::new();
        let mut buf = vec![0u8; 256 * 1024];
        loop {
            let n = f.read(&mut buf)?;
            if n == 0 {
                break;
            }
            hasher.update(&buf[..n]);
        }
        let digest = hasher.finalize();
        Ok(digest.to_hex().to_string())
    })
    .await
    .map_err(|e| S3Error::Io(std::io::Error::other(e.to_string())))??;
    Ok(hex)
}

fn update_active_progress(
    active_transfers: &Mutex<Vec<ActiveTransfer>>,
    display_key: &str,
    bytes: u64,
) {
    let mut list = active_transfers.lock().unwrap();
    if let Some(item) = list.iter_mut().find(|t| t.path == display_key) {
        item.completed_bytes = bytes;
        item.wire_bytes = bytes;
    }
}

fn s3_error_to_issue(err: &S3Error, src: &Path, dst_uri: &str) -> IssueRecord {
    let (status, reason, action) = match err {
        S3Error::Api {
            status: 403,
            message,
            ..
        } => (
            IssueStatus::Manual,
            IssueReason::PermissionDenied,
            format!("S3 access denied: {}", message),
        ),
        S3Error::Api {
            status: 404,
            message,
            ..
        } => (
            IssueStatus::Manual,
            IssueReason::Other("S3_NOT_FOUND".to_string()),
            format!("Check S3 bucket/endpoint: {}", message),
        ),
        e if e.is_retryable() => (
            IssueStatus::Retry,
            IssueReason::IoError,
            format!("Transient S3 error (re-run manifest): {}", e),
        ),
        e => (
            IssueStatus::Manual,
            IssueReason::Other("S3_ERROR".to_string()),
            e.to_string(),
        ),
    };

    IssueRecord {
        status,
        reason,
        action,
        src: src.to_string_lossy().to_string(),
        dst: dst_uri.to_string(),
    }
}

fn summarize_issues(issues: &[IssueRecord]) -> (IssueCounts, Vec<IssueSummaryItem>) {
    let mut counts = IssueCounts::default();
    for iss in issues {
        match iss.status {
            IssueStatus::Retry => counts.retry += 1,
            IssueStatus::Manual => counts.manual += 1,
            IssueStatus::Skipped => counts.skipped += 1,
        }
    }
    let recent = issues
        .iter()
        .rev()
        .take(50)
        .map(|i| IssueSummaryItem {
            status: i.status.as_str().to_string(),
            reason: i.reason.as_str().to_string(),
            src: i.src.clone(),
            dst: i.dst.clone(),
        })
        .collect();
    (counts, recent)
}
