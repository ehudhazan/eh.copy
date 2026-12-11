use crate::framing::{read_frame, write_frame};
use crate::tls::{compute_auth_tag, make_client_config, random_bytes};
use crate::NetError;
use ehc_codec::{blake3_hash, encode_small_batch, AdaptiveFileCodec};
use ehc_core::types::{
    ActiveTransfer, ClockInfo, CodecId, ControlMessage, CopyOptions, IssueCounts, IssueSummaryItem,
    NodeRole, OperatingMode, RemoteTarget, ResourceLimits, TelemetrySnapshot,
};
use ehc_core::manifest::{IssueRecord, IssueStatus};
use ehc_core::wire::{
    ChunkHeader, DataMessage, FileOpenRequest, HandshakeRequest, HandshakeResponse,
    SmallBatchEntry, SmallBatchHeader,
};
use ehc_governor::ResourceGovernor;
use ehc_storage::checkpoint::CheckpointJournal;
use ehc_storage::index::FileEntry;
use ehc_storage::walker::scan_pair_streaming;
use quinn::Endpoint;
use std::collections::HashSet;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::net::{SocketAddr, ToSocketAddrs};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, watch, Mutex, Notify};

#[derive(Debug, Clone, Default)]
pub struct ClientTransferStats {
    pub files_transferred: u64,
    pub files_skipped_unchanged: u64,
    pub files_skipped_resumed: u64,
    pub raw_bytes: u64,
    pub wire_bytes: u64,
    pub raw_frames: u64,
    pub compressed_frames: u64,
    pub stopped: bool,
}

/// Credit-based backpressure tracker issued by the receiver.
struct CreditLedger {
    avail_bytes: Mutex<u64>,
    avail_chunks: Mutex<u32>,
    notify: Notify,
}

impl CreditLedger {
    fn new(bytes: u64, chunks: u32) -> Arc<Self> {
        Arc::new(Self {
            avail_bytes: Mutex::new(bytes.max(1024 * 1024)),
            avail_chunks: Mutex::new(chunks.max(2)),
            notify: Notify::new(),
        })
    }

    async fn acquire(&self, bytes: u64) {
        loop {
            let notified = self.notify.notified();
            {
                let mut ab = self.avail_bytes.lock().await;
                let mut ac = self.avail_chunks.lock().await;
                if *ac > 0 && (*ab >= bytes || *ab > 0) {
                    *ab = ab.saturating_sub(bytes);
                    *ac -= 1;
                    return;
                }
            }
            notified.await;
        }
    }

    async fn release(&self, bytes: u64, chunks: u32) {
        {
            let mut ab = self.avail_bytes.lock().await;
            let mut ac = self.avail_chunks.lock().await;
            *ab = ab.saturating_add(bytes);
            *ac = ac.saturating_add(chunks);
        }
        self.notify.notify_waiters();
    }
}

pub struct EhcopyClient {
    conn: quinn::Connection,
    ctrl_send: Arc<Mutex<quinn::SendStream>>,
    governor: Arc<ResourceGovernor>,
    credits: Arc<CreditLedger>,
    pub server_clock: ClockInfo,
}

impl EhcopyClient {
    pub async fn connect(
        target: &RemoteTarget,
        token: &str,
        governor: Arc<ResourceGovernor>,
    ) -> Result<Self, NetError> {
        let addr_str = target.socket_addr_str();
        let addr: SocketAddr = addr_str
            .to_socket_addrs()?
            .next()
            .ok_or_else(|| NetError::Protocol(format!("cannot resolve {}", addr_str)))?;

        let bind_addr: SocketAddr = if addr.is_ipv6() {
            "[::]:0".parse().unwrap()
        } else {
            "0.0.0.0:0".parse().unwrap()
        };

        let (client_cfg, captured_fp) = make_client_config()?;
        let mut endpoint = Endpoint::client(bind_addr)?;
        endpoint.set_default_client_config(client_cfg);

        let conn = endpoint.connect(addr, "ehcopy.local")?.await?;
        let server_fp = captured_fp
            .lock()
            .unwrap()
            .ok_or_else(|| NetError::Tls("server certificate fingerprint missing".to_string()))?;

        // Open dedicated high-priority control stream
        let (mut ctrl_send, mut ctrl_recv) = conn.open_bi().await?;
        let client_nonce = random_bytes::<32>()?;
        let auth_tag = compute_auth_tag(token, &server_fp, &client_nonce);

        write_frame(
            &mut ctrl_send,
            &HandshakeRequest {
                protocol_version: 1,
                client_nonce,
                auth_tag,
                client_clock: ClockInfo::now_local(),
                client_limits: governor.active_limits(),
                target_subpath: target.subpath.clone(),
            },
        )
        .await?;

        let Some(resp) = read_frame::<HandshakeResponse>(&mut ctrl_recv).await? else {
            return Err(NetError::AuthFailed(
                "server closed before handshake ack".to_string(),
            ));
        };
        if !resp.accepted {
            return Err(NetError::AuthFailed(
                resp.error.unwrap_or_else(|| "rejected".to_string()),
            ));
        }

        // Apply strictest of initial limits
        governor.apply_limits(governor.active_limits().strictest(resp.server_limits));

        let credits = CreditLedger::new(resp.initial_credit_bytes, resp.initial_credit_chunks);
        let ctrl_send = Arc::new(Mutex::new(ctrl_send));

        // Spawn background control-stream listener for live bidirectional limit updates
        let gov_bg = Arc::clone(&governor);
        let credits_bg = Arc::clone(&credits);
        tokio::spawn(async move {
            while let Ok(Some(msg)) = read_frame::<ControlMessage>(&mut ctrl_recv).await {
                match msg {
                    ControlMessage::SetLimits(lim) => {
                        gov_bg.apply_limits(lim);
                    }
                    ControlMessage::Pause => gov_bg.set_paused(true),
                    ControlMessage::Resume => gov_bg.set_paused(false),
                    ControlMessage::CreditGrant { bytes, chunks } => {
                        credits_bg.release(bytes, chunks).await;
                    }
                    ControlMessage::Shutdown => break,
                    _ => {}
                }
            }
        });

        Ok(Self {
            conn,
            ctrl_send,
            governor,
            credits,
            server_clock: resp.server_clock,
        })
    }

    /// Push a live limit change from the client to the server (and apply locally).
    pub async fn set_limits(&self, limits: ResourceLimits) -> Result<(), NetError> {
        let effective = self.governor.apply_limits(limits);
        let mut s = self.ctrl_send.lock().await;
        write_frame(&mut s, &ControlMessage::SetLimits(effective)).await?;
        Ok(())
    }

    /// Copy a local file or directory tree to the connected remote server using a
    /// **streaming start-immediately pipeline** with Dual Lanes, 3-Tier Smart Compression,
    /// and persistent `checkpoint.redb` resume support.
    pub async fn copy_path(
        &self,
        src: &Path,
        state_dir: &Path,
        options: &CopyOptions,
    ) -> Result<ClientTransferStats, NetError> {
        self.copy_path_cancellable(src, state_dir, options, Arc::new(AtomicBool::new(false)))
            .await
    }

    /// Streaming client-server copy with an external `stop_flag` for clean Stop-All / Resume-Later.
    pub async fn copy_path_cancellable(
        &self,
        src: &Path,
        state_dir: &Path,
        options: &CopyOptions,
        stop_flag: Arc<AtomicBool>,
    ) -> Result<ClientTransferStats, NetError> {
        self.copy_path_with_telemetry(src, state_dir, options, stop_flag, None)
            .await
    }

    /// Streaming client-server copy with live 4 Hz `TelemetrySnapshot` reporting for TUI, IPC,
    /// `--json`, and plain-text progress logs.
    pub async fn copy_path_with_telemetry(
        &self,
        src: &Path,
        state_dir: &Path,
        options: &CopyOptions,
        stop_flag: Arc<AtomicBool>,
        telemetry_tx: Option<watch::Sender<TelemetrySnapshot>>,
    ) -> Result<ClientTransferStats, NetError> {
        let checkpoint = Arc::new(CheckpointJournal::open(state_dir, options.resume)?);
        let stats = Arc::new(Mutex::new(ClientTransferStats::default()));

        // Bounded streaming channel: scanner starts pushing immediately and pauses under backpressure
        const STREAM_QUEUE: usize = 2048;
        let (tx, mut rx) = mpsc::channel::<FileEntry>(STREAM_QUEUE);
        let src_owned = src.to_path_buf();
        let opts_scan = options.clone();
        let discovered_files = Arc::new(AtomicU64::new(0));
        let discovered_folders = Arc::new(AtomicU64::new(0));
        let discovered_bytes = Arc::new(AtomicU64::new(0));
        let scanning = Arc::new(AtomicBool::new(true));
        let completed_bytes = Arc::new(AtomicU64::new(0));
        let completed_dirs_set: Arc<std::sync::Mutex<HashSet<PathBuf>>> =
            Arc::new(std::sync::Mutex::new(HashSet::new()));
        let active_transfers: Arc<std::sync::Mutex<Vec<ActiveTransfer>>> =
            Arc::new(std::sync::Mutex::new(Vec::new()));
        let in_flight_small = Arc::new(AtomicUsize::new(0));
        let in_flight_large = Arc::new(AtomicUsize::new(0));
        let lane_notify = Arc::new(Notify::new());
        let first_err: Arc<std::sync::Mutex<Option<NetError>>> =
            Arc::new(std::sync::Mutex::new(None));
        let issues = Arc::new(std::sync::Mutex::new(Vec::new()));
        let stop_scan = Arc::clone(&stop_flag);
        let start_time = Instant::now();

        let telemetry_stop = Arc::new(AtomicBool::new(false));
        let telemetry_handle = {
            let tx_opt = telemetry_tx.clone();
            let ctrl_send_tel = Arc::clone(&self.ctrl_send);
            let gov = Arc::clone(&self.governor);
            let st_arc = Arc::clone(&stats);
            let df = Arc::clone(&discovered_files);
            let dfold = Arc::clone(&discovered_folders);
            let db = Arc::clone(&discovered_bytes);
            let sc = Arc::clone(&scanning);
            let cb = Arc::clone(&completed_bytes);
            let cdirs = Arc::clone(&completed_dirs_set);
            let act_tr = Arc::clone(&active_transfers);
            let if_small = Arc::clone(&in_flight_small);
            let if_large = Arc::clone(&in_flight_large);
            let iss = Arc::clone(&issues);
            let stop = Arc::clone(&telemetry_stop);
            let opts_tel = options.clone();
            let srv_clock = self.server_clock;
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
                    let st = st_arc.lock().await.clone();
                    let now_files = st.files_transferred
                        + st.files_skipped_unchanged
                        + st.files_skipped_resumed;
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
                    let snap = TelemetrySnapshot {
                        mode: OperatingMode::ClientServer,
                        role: NodeRole::Client,
                        source_clock: ClockInfo::now_local(),
                        target_clock: srv_clock.advance_secs(elapsed as i64),
                        active_schedule: "default".to_string(),
                        total_bytes,
                        completed_bytes: now_bytes,
                        total_files,
                        completed_files: now_files,
                        total_folders,
                        completed_folders: now_folders,
                        skipped_unchanged_files: st.files_skipped_unchanged
                            + st.files_skipped_resumed,
                        current_speed_bps: speed_bps,
                        speed_history_mbps: history.clone(),
                        files_per_sec,
                        raw_bytes_processed: st.raw_bytes,
                        wire_bytes_processed: st.wire_bytes,
                        raw_frames: st.raw_frames,
                        compressed_frames: st.compressed_frames,
                        active_connections: 1,
                        active_transfers: active_list,
                        copy_options: opts_tel.clone(),
                        max_parallel_lanes: gov.target_parallel_lanes(4) as u32,
                        active_limits: gov.active_limits(),
                        ram_used_bytes: gov.slab_pool.in_use_bytes(),
                        cpu_percent: gov.cpu.max_cpu_percent(),
                        small_lane_workers: if_small.load(Ordering::Relaxed) as u32,
                        large_lane_workers: if_large.load(Ordering::Relaxed) as u32,
                        pair_current: 1,
                        pair_total: 1,
                        scanning: is_scanning,
                        paused: gov.is_paused(),
                        finished: false,
                        eta_secs,
                        issue_counts: counts,
                        recent_issues: recent,
                    };
                    if let Some(ref tx) = tx_opt {
                        let _ = tx.send(snap.clone());
                    }
                    // Sync live totals/scanning/active files to the remote server for its TUI
                    if let Ok(mut s) = ctrl_send_tel.try_lock() {
                        let _ = write_frame(&mut s, &ControlMessage::Telemetry(Box::new(snap)))
                            .await;
                    }
                }
            })
        };

        let df_scan = Arc::clone(&discovered_files);
        let dfold_scan = Arc::clone(&discovered_folders);
        let db_scan = Arc::clone(&discovered_bytes);
        let sc_scan = Arc::clone(&scanning);
        let iss_scan = Arc::clone(&issues);
        let scanner = tokio::task::spawn_blocking(move || {
            scan_pair_streaming(
                0,
                &src_owned,
                Path::new(""),
                &opts_scan,
                &tx,
                &df_scan,
                &dfold_scan,
                &db_scan,
                &iss_scan,
                &stop_scan,
            );
            sc_scan.store(false, Ordering::SeqCst);
        });

        const MAX_BATCH_BYTES: usize = 2 * 1024 * 1024;
        const MAX_BATCH_FILES: usize = 500;

        let mut comp_meta: Vec<SmallBatchEntry> = Vec::new();
        let mut comp_raw: Vec<u8> = Vec::new();
        let mut comp_ckpt: Vec<(String, String, u64, i64)> = Vec::new();

        let mut incomp_meta: Vec<SmallBatchEntry> = Vec::new();
        let mut incomp_raw: Vec<u8> = Vec::new();
        let mut incomp_ckpt: Vec<(String, String, u64, i64)> = Vec::new();

        let next_file_id = AtomicU64::new(1);
        let mut worker_handles: Vec<tokio::task::JoinHandle<()>> = Vec::new();

        while let Some(entry) = rx.recv().await {
            if stop_flag.load(Ordering::Relaxed) || first_err.lock().unwrap().is_some() {
                break;
            }
            self.governor.wait_if_paused().await;
            if stop_flag.load(Ordering::Relaxed) || first_err.lock().unwrap().is_some() {
                break;
            }

            let src_key = entry.src_path.to_string_lossy().to_string();
            let dst_key = entry.rel_path.clone();

            // --resume: skip already-transferred files recorded in checkpoint.redb
            if options.resume
                && checkpoint.is_completed(&src_key, &dst_key, entry.size, entry.mtime_secs)
            {
                completed_bytes.fetch_add(entry.size, Ordering::Relaxed);
                let mut st = stats.lock().await;
                st.files_skipped_resumed += 1;
                continue;
            }

            if let Some(parent) = Path::new(&entry.rel_path).parent() {
                if !parent.as_os_str().is_empty() {
                    completed_dirs_set.lock().unwrap().insert(parent.to_path_buf());
                }
            }

            if entry.size < options.small_file_threshold {
                let src_p = entry.src_path.clone();
                let data = tokio::task::spawn_blocking(move || std::fs::read(&src_p))
                    .await
                    .map_err(|e| NetError::Protocol(e.to_string()))??;
                let data_for_hash = data.clone();
                let hash = self
                    .governor
                    .cpu
                    .spawn_async(move || blake3_hash(&data_for_hash))
                    .await;

                let (b_meta, b_raw, b_ckpt, compressible) = if entry.compressible_hint {
                    (&mut comp_meta, &mut comp_raw, &mut comp_ckpt, true)
                } else {
                    (&mut incomp_meta, &mut incomp_raw, &mut incomp_ckpt, false)
                };

                if !b_meta.is_empty()
                    && (b_raw.len() + data.len() > MAX_BATCH_BYTES
                        || b_meta.len() >= MAX_BATCH_FILES)
                {
                    wait_for_lane_slot(
                        &in_flight_small,
                        &in_flight_large,
                        &lane_notify,
                        &self.governor,
                        4,
                    )
                    .await;
                    in_flight_small.fetch_add(1, Ordering::Relaxed);

                    let entries = std::mem::take(b_meta);
                    let raw = std::mem::take(b_raw);
                    let ckpt_items = std::mem::take(b_ckpt);
                    let conn = self.conn.clone();
                    let gov = Arc::clone(&self.governor);
                    let credits = Arc::clone(&self.credits);
                    let st_arc = Arc::clone(&stats);
                    let cb = Arc::clone(&completed_bytes);
                    let act = Arc::clone(&active_transfers);
                    let ckpt = Arc::clone(&checkpoint);
                    let if_s = Arc::clone(&in_flight_small);
                    let notify = Arc::clone(&lane_notify);
                    let err_slot = Arc::clone(&first_err);
                    worker_handles.push(tokio::spawn(async move {
                        let res = flush_small_batch_task(
                            conn,
                            gov,
                            credits,
                            entries,
                            raw,
                            compressible,
                            st_arc,
                            cb,
                            act,
                        )
                        .await;
                        match res {
                            Ok(()) => {
                                let _ = ckpt.mark_completed_batch(&ckpt_items);
                            }
                            Err(e) => {
                                let mut g = err_slot.lock().unwrap();
                                if g.is_none() {
                                    *g = Some(e);
                                }
                            }
                        }
                        if_s.fetch_sub(1, Ordering::Relaxed);
                        notify.notify_waiters();
                    }));
                }

                b_raw.extend_from_slice(&data);
                b_meta.push(SmallBatchEntry {
                    rel_path: entry.rel_path.clone(),
                    raw_len: data.len() as u32,
                    mtime_secs: entry.mtime_secs,
                    mode: entry.mode,
                    blake3_hash: hash,
                });
                b_ckpt.push((src_key, dst_key, entry.size, entry.mtime_secs));
            } else {
                // Large-File Lane: acquire dynamic lane slot and stream concurrently over QUIC
                wait_for_lane_slot(
                    &in_flight_small,
                    &in_flight_large,
                    &lane_notify,
                    &self.governor,
                    4,
                )
                .await;
                in_flight_large.fetch_add(1, Ordering::Relaxed);

                let file_id = next_file_id.fetch_add(1, Ordering::Relaxed);
                let conn = self.conn.clone();
                let gov = Arc::clone(&self.governor);
                let credits = Arc::clone(&self.credits);
                let opts_w = options.clone();
                let st_arc = Arc::clone(&stats);
                let cb = Arc::clone(&completed_bytes);
                let act = Arc::clone(&active_transfers);
                let ckpt = Arc::clone(&checkpoint);
                let stop_w = Arc::clone(&stop_flag);
                let if_l = Arc::clone(&in_flight_large);
                let notify = Arc::clone(&lane_notify);
                let err_slot = Arc::clone(&first_err);
                worker_handles.push(tokio::spawn(async move {
                    let res = send_large_file_task(
                        conn,
                        gov,
                        credits,
                        file_id,
                        &entry,
                        &opts_w,
                        &st_arc,
                        &cb,
                        &act,
                        &stop_w,
                    )
                    .await;
                    match res {
                        Ok(true) => {
                            let _ = ckpt.mark_completed(
                                &src_key,
                                &dst_key,
                                entry.size,
                                entry.mtime_secs,
                            );
                        }
                        Ok(false) => {}
                        Err(e) => {
                            let mut g = err_slot.lock().unwrap();
                            if g.is_none() {
                                *g = Some(e);
                            }
                        }
                    }
                    if_l.fetch_sub(1, Ordering::Relaxed);
                    notify.notify_waiters();
                }));
            }

            if worker_handles.len() >= 64 {
                worker_handles.retain(|h| !h.is_finished());
            }
        }

        // Flush any remaining buffered small-file micro-batches concurrently
        for (b_meta, b_raw, b_ckpt, compressible) in [
            (&mut comp_meta, &mut comp_raw, &mut comp_ckpt, true),
            (&mut incomp_meta, &mut incomp_raw, &mut incomp_ckpt, false),
        ] {
            if !b_meta.is_empty() && first_err.lock().unwrap().is_none() {
                wait_for_lane_slot(
                    &in_flight_small,
                    &in_flight_large,
                    &lane_notify,
                    &self.governor,
                    4,
                )
                .await;
                in_flight_small.fetch_add(1, Ordering::Relaxed);

                let entries = std::mem::take(b_meta);
                let raw = std::mem::take(b_raw);
                let ckpt_items = std::mem::take(b_ckpt);
                let conn = self.conn.clone();
                let gov = Arc::clone(&self.governor);
                let credits = Arc::clone(&self.credits);
                let st_arc = Arc::clone(&stats);
                let cb = Arc::clone(&completed_bytes);
                let act = Arc::clone(&active_transfers);
                let ckpt = Arc::clone(&checkpoint);
                let if_s = Arc::clone(&in_flight_small);
                let notify = Arc::clone(&lane_notify);
                let err_slot = Arc::clone(&first_err);
                worker_handles.push(tokio::spawn(async move {
                    let res = flush_small_batch_task(
                        conn,
                        gov,
                        credits,
                        entries,
                        raw,
                        compressible,
                        st_arc,
                        cb,
                        act,
                    )
                    .await;
                    match res {
                        Ok(()) => {
                            let _ = ckpt.mark_completed_batch(&ckpt_items);
                        }
                        Err(e) => {
                            let mut g = err_slot.lock().unwrap();
                            if g.is_none() {
                                *g = Some(e);
                            }
                        }
                    }
                    if_s.fetch_sub(1, Ordering::Relaxed);
                    notify.notify_waiters();
                }));
            }
        }

        drop(rx);
        for h in worker_handles {
            let _ = h.await;
        }
        let _ = scanner.await;

        telemetry_stop.store(true, Ordering::Relaxed);
        let _ = telemetry_handle.await;

        if let Some(err) = first_err.lock().unwrap().take() {
            return Err(err);
        }

        let mut final_stats = stats.lock().await.clone();
        final_stats.stopped = stop_flag.load(Ordering::Relaxed);

        let total_files = discovered_files.load(Ordering::Relaxed);
        let total_folders = discovered_folders.load(Ordering::Relaxed);
        let total_bytes = discovered_bytes.load(Ordering::Relaxed);
        let done_bytes = completed_bytes.load(Ordering::Relaxed);
        let done_files = final_stats.files_transferred
            + final_stats.files_skipped_unchanged
            + final_stats.files_skipped_resumed;
        let (counts, recent) = summarize_issues(&issues.lock().unwrap());
        let final_snap = TelemetrySnapshot {
            mode: OperatingMode::ClientServer,
            role: NodeRole::Client,
            source_clock: ClockInfo::now_local(),
            target_clock: self
                .server_clock
                .advance_secs(start_time.elapsed().as_secs() as i64),
            active_schedule: "default".to_string(),
            total_bytes,
            completed_bytes: done_bytes,
            total_files,
            completed_files: done_files,
            total_folders,
            completed_folders: if final_stats.stopped {
                (completed_dirs_set.lock().unwrap().len() as u64).min(total_folders)
            } else {
                total_folders
            },
            skipped_unchanged_files: final_stats.files_skipped_unchanged
                + final_stats.files_skipped_resumed,
            current_speed_bps: 0,
            speed_history_mbps: Vec::new(),
            files_per_sec: 0.0,
            raw_bytes_processed: final_stats.raw_bytes,
            wire_bytes_processed: final_stats.wire_bytes,
            raw_frames: final_stats.raw_frames,
            compressed_frames: final_stats.compressed_frames,
            active_connections: 1,
            active_transfers: Vec::new(),
            copy_options: options.clone(),
            max_parallel_lanes: self.governor.target_parallel_lanes(4) as u32,
            active_limits: self.governor.active_limits(),
            ram_used_bytes: 0,
            cpu_percent: self.governor.cpu.max_cpu_percent(),
            small_lane_workers: 0,
            large_lane_workers: 0,
            pair_current: 1,
            pair_total: 1,
            scanning: false,
            paused: false,
            finished: true,
            eta_secs: Some(0),
            issue_counts: counts,
            recent_issues: recent,
        };
        if let Some(tx) = &telemetry_tx {
            let _ = tx.send(final_snap.clone());
        }
        {
            let mut s = self.ctrl_send.lock().await;
            let _ = write_frame(&mut s, &ControlMessage::Telemetry(Box::new(final_snap))).await;
        }

        Ok(final_stats)
    }

    pub fn close(&self) {
        self.conn.close(0u32.into(), b"client done");
    }
}

async fn wait_for_lane_slot(
    in_flight_small: &AtomicUsize,
    in_flight_large: &AtomicUsize,
    lane_notify: &Notify,
    governor: &ResourceGovernor,
    base_min: usize,
) {
    loop {
        let total =
            in_flight_small.load(Ordering::Relaxed) + in_flight_large.load(Ordering::Relaxed);
        if total < governor.target_parallel_lanes(base_min) {
            return;
        }
        let notified = lane_notify.notified();
        let _ = tokio::time::timeout(Duration::from_millis(50), notified).await;
    }
}

#[allow(clippy::too_many_arguments)]
async fn flush_small_batch_task(
    conn: quinn::Connection,
    governor: Arc<ResourceGovernor>,
    credits: Arc<CreditLedger>,
    entries: Vec<SmallBatchEntry>,
    raw: Vec<u8>,
    compressible: bool,
    stats: Arc<Mutex<ClientTransferStats>>,
    completed_bytes: Arc<AtomicU64>,
    active_transfers: Arc<std::sync::Mutex<Vec<ActiveTransfer>>>,
) -> Result<(), NetError> {
    let raw_len = raw.len() as u32;
    let file_count = entries.len() as u64;
    let sample_name = entries
        .first()
        .map(|e| format!("{} (+{} files)", e.rel_path, file_count.saturating_sub(1)))
        .unwrap_or_else(|| format!("batch ({} files)", file_count));

    let (codec, wire_payload) = governor
        .cpu
        .spawn_async(move || encode_small_batch(&raw, compressible))
        .await;

    let wire_len = wire_payload.len() as u32;
    let codec_name = codec_label(codec).to_string();
    {
        let mut list = active_transfers.lock().unwrap();
        list.push(ActiveTransfer {
            path: sample_name.clone(),
            lane: "BATCH".to_string(),
            codec: codec_name,
            completed_bytes: raw_len as u64,
            total_bytes: raw_len as u64,
            wire_bytes: wire_len as u64,
        });
    }

    let send_res: Result<(), NetError> = async {
        credits.acquire(wire_len as u64).await;
        governor.bandwidth.acquire(wire_len as u64).await;

        let (mut send, mut recv) = conn.open_bi().await?;
        write_frame(
            &mut send,
            &DataMessage::SmallBatch {
                header: SmallBatchHeader {
                    codec,
                    raw_total_len: raw_len,
                    wire_len,
                    entries,
                },
                payload: wire_payload,
            },
        )
        .await?;

        match read_frame::<DataMessage>(&mut recv).await? {
            Some(DataMessage::Ack {
                ok: true,
                bytes_released,
                chunks_released,
                ..
            }) => {
                credits
                    .release(bytes_released.max(wire_len as u64), chunks_released.max(1))
                    .await;
                completed_bytes.fetch_add(raw_len as u64, Ordering::Relaxed);
                let mut st = stats.lock().await;
                st.files_transferred += file_count;
                st.raw_bytes += raw_len as u64;
                st.wire_bytes += wire_len as u64;
                if codec == CodecId::Raw {
                    st.raw_frames += 1;
                } else {
                    st.compressed_frames += 1;
                }
            }
            Some(DataMessage::Ack { error, .. }) => {
                return Err(NetError::Protocol(
                    error.unwrap_or_else(|| "small batch rejected".to_string()),
                ));
            }
            _ => return Err(NetError::Protocol("missing small batch ack".to_string())),
        }

        write_frame(&mut send, &DataMessage::BatchDone).await?;
        let _ = read_frame::<DataMessage>(&mut recv).await?;
        Ok(())
    }
    .await;

    active_transfers
        .lock()
        .unwrap()
        .retain(|t| t.path != sample_name);

    send_res
}

#[allow(clippy::too_many_arguments)]
async fn send_large_file_task(
    conn: quinn::Connection,
    governor: Arc<ResourceGovernor>,
    credits: Arc<CreditLedger>,
    file_id: u64,
    entry: &FileEntry,
    options: &CopyOptions,
    stats: &Arc<Mutex<ClientTransferStats>>,
    completed_bytes: &AtomicU64,
    active_transfers: &Arc<std::sync::Mutex<Vec<ActiveTransfer>>>,
    stop_flag: &AtomicBool,
) -> Result<bool, NetError> {
    let (mut send, mut recv) = conn.open_bi().await?;

    write_frame(
        &mut send,
        &DataMessage::FileOpen(FileOpenRequest {
            file_id,
            rel_path: entry.rel_path.clone(),
            total_size: entry.size,
            mtime_secs: entry.mtime_secs,
            mode: entry.mode,
            sync_check: options.sync,
        }),
    )
    .await?;

    match read_frame::<DataMessage>(&mut recv).await? {
        Some(DataMessage::FileOpenAck(ack)) => {
            if let Some(err) = ack.error {
                return Err(NetError::Protocol(err));
            }
            if ack.skip_unchanged {
                completed_bytes.fetch_add(entry.size, Ordering::Relaxed);
                stats.lock().await.files_skipped_unchanged += 1;
                write_frame(&mut send, &DataMessage::BatchDone).await?;
                let _ = read_frame::<DataMessage>(&mut recv).await?;
                return Ok(true);
            }
        }
        _ => return Err(NetError::Protocol("missing FileOpenAck".to_string())),
    }

    let mut adaptive = AdaptiveFileCodec::for_path(&entry.src_path, CodecId::Lz4);
    let chunk_size = options.chunk_size.min(governor.slab_pool.slab_size());
    let mut offset = 0u64;
    let mut file_wire = 0u64;

    while offset < entry.size {
        if stop_flag.load(Ordering::Relaxed) {
            active_transfers
                .lock()
                .unwrap()
                .retain(|t| t.path != entry.rel_path);
            write_frame(&mut send, &DataMessage::BatchDone).await?;
            let _ = read_frame::<DataMessage>(&mut recv).await?;
            return Ok(false);
        }
        governor.wait_if_paused().await;
        let _slab = governor.slab_pool.acquire().await;

        let src_p = entry.src_path.clone();
        let to_read = ((entry.size - offset) as usize).min(chunk_size);
        let cur_off = offset;
        let raw_chunk = tokio::task::spawn_blocking(move || -> std::io::Result<Vec<u8>> {
            let mut f = File::open(&src_p)?;
            f.seek(SeekFrom::Start(cur_off))?;
            let mut buf = vec![0u8; to_read];
            f.read_exact(&mut buf)?;
            Ok(buf)
        })
        .await
        .map_err(|e| NetError::Protocol(e.to_string()))??;

        let raw_len = raw_chunk.len() as u32;
        let mut codec_state = adaptive.clone();
        let (codec_used, wire_payload, hash, updated_state) = governor
            .cpu
            .spawn_async(move || {
                let h = blake3_hash(&raw_chunk);
                let (c, wire) = codec_state.encode_chunk(&raw_chunk);
                (c, wire, h, codec_state)
            })
            .await;
        adaptive = updated_state;

        let wire_len = wire_payload.len() as u32;
        credits.acquire(wire_len as u64).await;
        governor.bandwidth.acquire(wire_len as u64).await;

        write_frame(
            &mut send,
            &DataMessage::Chunk {
                header: ChunkHeader {
                    file_id,
                    byte_offset: cur_off,
                    raw_len,
                    wire_len,
                    codec: codec_used,
                    blake3_hash: hash,
                },
                payload: wire_payload,
            },
        )
        .await?;

        match read_frame::<DataMessage>(&mut recv).await? {
            Some(DataMessage::Ack {
                ok: true,
                bytes_released,
                chunks_released,
                ..
            }) => {
                credits
                    .release(bytes_released.max(wire_len as u64), chunks_released.max(1))
                    .await;
                completed_bytes.fetch_add(raw_len as u64, Ordering::Relaxed);
                let mut st = stats.lock().await;
                st.raw_bytes += raw_len as u64;
                st.wire_bytes += wire_len as u64;
                if codec_used == CodecId::Raw {
                    st.raw_frames += 1;
                } else {
                    st.compressed_frames += 1;
                }
            }
            Some(DataMessage::Ack { error, .. }) => {
                active_transfers
                    .lock()
                    .unwrap()
                    .retain(|t| t.path != entry.rel_path);
                return Err(NetError::Protocol(
                    error.unwrap_or_else(|| "chunk rejected".to_string()),
                ));
            }
            _ => {
                active_transfers
                    .lock()
                    .unwrap()
                    .retain(|t| t.path != entry.rel_path);
                return Err(NetError::Protocol("missing chunk ack".to_string()));
            }
        }

        offset += raw_len as u64;
        file_wire += wire_len as u64;
        {
            let mut list = active_transfers.lock().unwrap();
            list.retain(|t| t.path != entry.rel_path);
            list.push(ActiveTransfer {
                path: entry.rel_path.clone(),
                lane: "LARGE".to_string(),
                codec: codec_label(codec_used).to_string(),
                completed_bytes: offset,
                total_bytes: entry.size,
                wire_bytes: file_wire,
            });
        }
    }

    active_transfers
        .lock()
        .unwrap()
        .retain(|t| t.path != entry.rel_path);

    write_frame(
        &mut send,
        &DataMessage::FileClose {
            file_id,
            mtime_secs: entry.mtime_secs,
            mode: entry.mode,
            preserve_meta: options.preserve_meta,
        },
    )
    .await?;
    let _ = read_frame::<DataMessage>(&mut recv).await?;

    write_frame(&mut send, &DataMessage::BatchDone).await?;
    let _ = read_frame::<DataMessage>(&mut recv).await?;

    stats.lock().await.files_transferred += 1;
    Ok(true)
}

fn codec_label(codec: CodecId) -> &'static str {
    match codec {
        CodecId::Raw => "RAW",
        CodecId::Lz4 => "LZ4",
        CodecId::Zstd => "ZSTD",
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
        .take(25)
        .map(|iss| IssueSummaryItem {
            status: iss.status.as_str().to_string(),
            reason: iss.reason.to_string(),
            src: iss.src.clone(),
            dst: iss.dst.clone(),
        })
        .collect();
    (counts, recent)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::server::EhcopyServer;
    use ehc_storage::engine::hash_file_blake3;
    use std::time::Duration;

    #[tokio::test]
    async fn test_milestone3_loopback_client_server_codec_and_live_limits() {
        let tmp = tempfile::tempdir().unwrap();
        let src_dir = tmp.path().join("src");
        let srv_root = tmp.path().join("srv_root");
        let state_dir = tmp.path().join("state");
        std::fs::create_dir_all(&src_dir).unwrap();

        // 1. Originally compressed .zst and .jpg files -> MUST transmit as RAW and match byte-for-byte
        let zst_payload =
            zstd::bulk::compress(b"already compressed payload\n".repeat(10_000).as_slice(), 3)
                .unwrap();
        std::fs::write(src_dir.join("archive.zst"), &zst_payload).unwrap();

        let mut jpg_payload = vec![0xFF, 0xD8, 0xFF, 0xE0];
        jpg_payload.extend_from_slice(&vec![0xAB; 300 * 1024]);
        std::fs::write(src_dir.join("photo.jpg"), &jpg_payload).unwrap();

        // 2. Large compressible text/log file -> MUST compress on client and match byte-for-byte
        let log_payload =
            b"2026-12-11 INFO client-server compression verification line\n".repeat(10_000);
        std::fs::write(src_dir.join("server.log"), &log_payload).unwrap();

        // 3. Small compressible files -> Small-file lane Zstd micro-batch
        for i in 0..25 {
            std::fs::write(
                src_dir.join(format!("small_{}.txt", i)),
                format!("small file repeating content {}\n", i).repeat(50),
            )
            .unwrap();
        }

        let srv_gov = ResourceGovernor::new(
            ResourceLimits {
                max_speed_bps: None,
                max_ram_bytes: 32 * 1024 * 1024,
                max_cpu_percent: 80,
            },
            Some(ResourceLimits {
                max_speed_bps: None,
                max_ram_bytes: 64 * 1024 * 1024,
                max_cpu_percent: 90,
            }),
            1024 * 1024,
        );
        let token = crate::tls::generate_random_token();
        let server = EhcopyServer::start(
            "127.0.0.1:0".parse().unwrap(),
            srv_root.clone(),
            token.clone(),
            Arc::clone(&srv_gov),
        )
        .await
        .unwrap();

        let target = RemoteTarget {
            host: "127.0.0.1".to_string(),
            port: server.local_addr.port(),
            subpath: "backup".to_string(),
        };

        let cli_gov = ResourceGovernor::new(
            ResourceLimits {
                max_speed_bps: None,
                max_ram_bytes: 32 * 1024 * 1024,
                max_cpu_percent: 80,
            },
            None,
            1024 * 1024,
        );

        let client = EhcopyClient::connect(&target, &token, Arc::clone(&cli_gov))
            .await
            .unwrap();

        // Test live bidirectional limit updates (client -> server, and server -> client)
        client
            .set_limits(ResourceLimits {
                max_speed_bps: Some(100 * 1024 * 1024),
                max_ram_bytes: 16 * 1024 * 1024,
                max_cpu_percent: 60,
            })
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(srv_gov.active_limits().max_cpu_percent, 60);

        server.push_limits(ResourceLimits {
            max_speed_bps: Some(200 * 1024 * 1024),
            max_ram_bytes: 32 * 1024 * 1024,
            max_cpu_percent: 75,
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(cli_gov.active_limits().max_cpu_percent, 75);

        let (tel_tx, tel_rx) = watch::channel(TelemetrySnapshot::default());
        let stats = client
            .copy_path_with_telemetry(
                &src_dir,
                &state_dir,
                &CopyOptions::default(),
                Arc::new(AtomicBool::new(false)),
                Some(tel_tx),
            )
            .await
            .unwrap();

        let final_snap = tel_rx.borrow().clone();
        assert!(final_snap.finished);
        assert_eq!(final_snap.mode, OperatingMode::ClientServer);
        assert_eq!(final_snap.completed_files, 28);
        assert_eq!(final_snap.raw_bytes_processed, stats.raw_bytes);
        assert_eq!(final_snap.wire_bytes_processed, stats.wire_bytes);
        assert_eq!(server.stats.files_received.load(Ordering::Relaxed), 28);
        assert_eq!(
            server.stats.raw_bytes_received.load(Ordering::Relaxed),
            stats.raw_bytes
        );

        assert_eq!(stats.files_transferred, 28);
        assert!(stats.raw_frames >= 1, "expected RAW frames for .zst/.jpg");
        assert!(
            stats.compressed_frames >= 1,
            "expected compressed frames for logs/text"
        );
        assert!(
            stats.wire_bytes < stats.raw_bytes,
            "expected net compression savings"
        );

        // Verify byte-for-byte equality on server
        let dst_base = srv_root.join("backup");
        assert_eq!(
            hash_file_blake3(&src_dir.join("archive.zst")).unwrap(),
            hash_file_blake3(&dst_base.join("archive.zst")).unwrap()
        );
        assert_eq!(
            hash_file_blake3(&src_dir.join("photo.jpg")).unwrap(),
            hash_file_blake3(&dst_base.join("photo.jpg")).unwrap()
        );
        assert_eq!(
            hash_file_blake3(&src_dir.join("server.log")).unwrap(),
            hash_file_blake3(&dst_base.join("server.log")).unwrap()
        );
        assert_eq!(
            hash_file_blake3(&src_dir.join("small_0.txt")).unwrap(),
            hash_file_blake3(&dst_base.join("small_0.txt")).unwrap()
        );

        // Verify --resume skips all 28 already-transferred files via checkpoint.redb
        let resume_opts = CopyOptions {
            resume: true,
            ..CopyOptions::default()
        };
        let resumed_stats = client
            .copy_path(&src_dir, &state_dir, &resume_opts)
            .await
            .unwrap();
        assert_eq!(resumed_stats.files_skipped_resumed, 28);
        assert_eq!(resumed_stats.files_transferred, 0);

        client.close();
        server.shutdown();
    }
}
