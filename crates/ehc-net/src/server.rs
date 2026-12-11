use crate::framing::{read_frame, write_frame};
use crate::tls::{compute_auth_tag, generate_ephemeral_cert, make_server_config, verify_auth_tag};
use crate::NetError;
use ehc_codec::{blake3_hash, decode_payload};
use ehc_core::types::{ClockInfo, CodecId, ControlMessage, ResourceLimits, TelemetrySnapshot};
use ehc_core::wire::{DataMessage, FileOpenResponse, HandshakeRequest, HandshakeResponse};
use ehc_governor::ResourceGovernor;
use ehc_storage::fastpath::{apply_metadata, preallocate_file, read_meta_mtime_mode};
use quinn::Endpoint;
use std::collections::HashMap;
use std::fs::OpenOptions;
use std::io::{Seek, SeekFrom, Write};
use std::net::SocketAddr;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tokio::sync::{broadcast, Mutex};

#[derive(Debug, Default)]
pub struct ServerStats {
    pub active_connections: AtomicU64,
    pub files_received: AtomicU64,
    pub files_skipped_unchanged: AtomicU64,
    pub raw_bytes_received: AtomicU64,
    pub wire_bytes_received: AtomicU64,
    pub raw_frames: AtomicU64,
    pub compressed_frames: AtomicU64,
    pub client_telemetry: std::sync::Mutex<Option<TelemetrySnapshot>>,
}

pub struct ServerHandle {
    pub local_addr: SocketAddr,
    pub token: String,
    pub cert_fingerprint: [u8; 32],
    pub stats: Arc<ServerStats>,
    control_tx: broadcast::Sender<ControlMessage>,
    endpoint: Endpoint,
}

impl ServerHandle {
    /// Push a live limit update from the server side to all connected clients.
    pub fn push_limits(&self, limits: ResourceLimits) {
        let _ = self.control_tx.send(ControlMessage::SetLimits(limits));
    }

    pub fn shutdown(&self) {
        let _ = self.control_tx.send(ControlMessage::Shutdown);
        self.endpoint.close(0u32.into(), b"server shutdown");
    }
}

pub struct EhcopyServer;

impl EhcopyServer {
    /// Start the QUIC server listening on `listen_addr` writing into `root_dir`.
    pub async fn start(
        listen_addr: SocketAddr,
        root_dir: PathBuf,
        token: String,
        governor: Arc<ResourceGovernor>,
    ) -> Result<ServerHandle, NetError> {
        std::fs::create_dir_all(&root_dir)?;
        let cert = generate_ephemeral_cert()?;
        let fingerprint = cert.fingerprint;
        let server_cfg = make_server_config(&cert)?;
        let endpoint = Endpoint::server(server_cfg, listen_addr)?;
        let local_addr = endpoint.local_addr()?;

        let (control_tx, _) = broadcast::channel::<ControlMessage>(64);
        let stats = Arc::new(ServerStats::default());
        let handle = ServerHandle {
            local_addr,
            token: token.clone(),
            cert_fingerprint: fingerprint,
            stats: Arc::clone(&stats),
            control_tx: control_tx.clone(),
            endpoint: endpoint.clone(),
        };

        tokio::spawn(async move {
            while let Some(incoming) = endpoint.accept().await {
                let root = root_dir.clone();
                let tok = token.clone();
                let gov = Arc::clone(&governor);
                let ctrl_tx = control_tx.clone();
                let srv_stats = Arc::clone(&stats);
                tokio::spawn(async move {
                    if let Ok(conn) = incoming.await {
                        srv_stats.active_connections.fetch_add(1, Ordering::Relaxed);
                        if let Err(e) = handle_connection(
                            conn,
                            root,
                            tok,
                            fingerprint,
                            gov,
                            ctrl_tx,
                            Arc::clone(&srv_stats),
                        )
                        .await
                        {
                            tracing::warn!("client connection ended: {}", e);
                        }
                        srv_stats.active_connections.fetch_sub(1, Ordering::Relaxed);
                    }
                });
            }
        });

        Ok(handle)
    }
}

async fn handle_connection(
    conn: quinn::Connection,
    root_dir: PathBuf,
    token: String,
    cert_fingerprint: [u8; 32],
    governor: Arc<ResourceGovernor>,
    server_ctrl_tx: broadcast::Sender<ControlMessage>,
    stats: Arc<ServerStats>,
) -> Result<(), NetError> {
    let peer = conn.remote_address();
    let conn_start = std::time::Instant::now();
    // Stream 1: Dedicated High-Priority Control Stream
    let (mut ctrl_send, mut ctrl_recv) = conn.accept_bi().await?;
    let Some(hs) = read_frame::<HandshakeRequest>(&mut ctrl_recv).await? else {
        return Err(NetError::AuthFailed("empty handshake".to_string()));
    };

    let expected_tag = compute_auth_tag(&token, &cert_fingerprint, &hs.client_nonce);
    if !verify_auth_tag(&expected_tag, &hs.auth_tag) {
        tracing::warn!("auth rejected from {}: invalid pairing token", peer);
        let _ = write_frame(
            &mut ctrl_send,
            &HandshakeResponse {
                accepted: false,
                error: Some("invalid pairing token".to_string()),
                server_clock: ClockInfo::now_local(),
                server_limits: governor.active_limits(),
                initial_credit_bytes: 0,
                initial_credit_chunks: 0,
            },
        )
        .await;
        let _ = ctrl_send.finish();
        let _ = tokio::time::timeout(std::time::Duration::from_millis(250), ctrl_send.stopped())
            .await;
        return Err(NetError::AuthFailed("invalid pairing token".to_string()));
    }

    let base_dir = match safe_join(&root_dir, &hs.target_subpath)
        .and_then(|p| std::fs::create_dir_all(&p).map(|_| p).map_err(NetError::from))
    {
        Ok(p) => p,
        Err(e) => {
            tracing::warn!("handshake target error from {}: {}", peer, e);
            let _ = write_frame(
                &mut ctrl_send,
                &HandshakeResponse {
                    accepted: false,
                    error: Some(e.to_string()),
                    server_clock: ClockInfo::now_local(),
                    server_limits: governor.active_limits(),
                    initial_credit_bytes: 0,
                    initial_credit_chunks: 0,
                },
            )
            .await;
            let _ = ctrl_send.finish();
            let _ =
                tokio::time::timeout(std::time::Duration::from_millis(250), ctrl_send.stopped())
                    .await;
            return Err(e);
        }
    };
    tracing::info!(
        "client connected: {} -> /{}",
        peer,
        hs.target_subpath.trim_start_matches('/')
    );

    let initial_credit_bytes = governor.slab_pool.max_bytes().max(4 * 1024 * 1024);
    let initial_credit_chunks =
        ((initial_credit_bytes / (governor.slab_pool.slab_size() as u64)).max(4)) as u32;

    write_frame(
        &mut ctrl_send,
        &HandshakeResponse {
            accepted: true,
            error: None,
            server_clock: ClockInfo::now_local(),
            server_limits: governor.active_limits(),
            initial_credit_bytes,
            initial_credit_chunks,
        },
    )
    .await?;

    // Spawn dedicated control stream loops (inbound from client + outbound server pushes)
    let ctrl_send = Arc::new(Mutex::new(ctrl_send));
    let ctrl_send_out = Arc::clone(&ctrl_send);
    let mut server_ctrl_rx = server_ctrl_tx.subscribe();
    let gov_out = Arc::clone(&governor);
    let out_task = tokio::spawn(async move {
        while let Ok(msg) = server_ctrl_rx.recv().await {
            if let ControlMessage::SetLimits(lim) = msg {
                let effective = gov_out.apply_limits(lim);
                let mut s = ctrl_send_out.lock().await;
                if write_frame(&mut s, &ControlMessage::SetLimits(effective))
                    .await
                    .is_err()
                {
                    break;
                }
            } else {
                let mut s = ctrl_send_out.lock().await;
                if write_frame(&mut s, &msg).await.is_err() {
                    break;
                }
            }
        }
    });

    let gov_in = Arc::clone(&governor);
    let ctrl_send_in = Arc::clone(&ctrl_send);
    let stats_in = Arc::clone(&stats);
    let in_task = tokio::spawn(async move {
        while let Ok(Some(msg)) = read_frame::<ControlMessage>(&mut ctrl_recv).await {
            match msg {
                ControlMessage::SetLimits(requested) => {
                    // Enforce local hard safety ceiling!
                    let effective = gov_in.apply_limits(requested);
                    let mut s = ctrl_send_in.lock().await;
                    let _ = write_frame(&mut s, &ControlMessage::SetLimits(effective)).await;
                }
                ControlMessage::Telemetry(snap) => {
                    *stats_in.client_telemetry.lock().unwrap() = Some(*snap);
                }
                ControlMessage::Pause => gov_in.set_paused(true),
                ControlMessage::Resume => gov_in.set_paused(false),
                ControlMessage::Shutdown => break,
                _ => {}
            }
        }
    });

    let open_files: Arc<Mutex<HashMap<u64, PathBuf>>> = Arc::new(Mutex::new(HashMap::new()));
    let conn_files = Arc::new(AtomicU64::new(0));
    let conn_skipped = Arc::new(AtomicU64::new(0));
    let conn_raw = Arc::new(AtomicU64::new(0));
    let conn_wire = Arc::new(AtomicU64::new(0));

    // Accept multiplexed data streams
    loop {
        let stream = match conn.accept_bi().await {
            Ok(s) => s,
            Err(_) => break,
        };
        let base = base_dir.clone();
        let files = Arc::clone(&open_files);
        let gov = Arc::clone(&governor);
        let st = Arc::clone(&stats);
        let cf = Arc::clone(&conn_files);
        let cs = Arc::clone(&conn_skipped);
        let cr = Arc::clone(&conn_raw);
        let cw = Arc::clone(&conn_wire);
        tokio::spawn(async move {
            let (mut send, mut recv) = stream;
            while let Ok(Some(msg)) = read_frame::<DataMessage>(&mut recv).await {
                match msg {
                    DataMessage::FileOpen(req) => {
                        let resp = handle_file_open(&base, &req, &files).await;
                        if resp.skip_unchanged {
                            st.files_skipped_unchanged.fetch_add(1, Ordering::Relaxed);
                            cs.fetch_add(1, Ordering::Relaxed);
                        }
                        if write_frame(&mut send, &DataMessage::FileOpenAck(resp))
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                    DataMessage::Chunk { header, payload } => {
                        let raw_len = header.raw_len as u64;
                        let wire_len = payload.len() as u64;
                        let is_raw = header.codec == CodecId::Raw;
                        let ack = handle_chunk(header, payload, &files, &gov).await;
                        if matches!(ack, DataMessage::Ack { ok: true, .. }) {
                            st.raw_bytes_received.fetch_add(raw_len, Ordering::Relaxed);
                            st.wire_bytes_received.fetch_add(wire_len, Ordering::Relaxed);
                            if is_raw {
                                st.raw_frames.fetch_add(1, Ordering::Relaxed);
                            } else {
                                st.compressed_frames.fetch_add(1, Ordering::Relaxed);
                            }
                            cr.fetch_add(raw_len, Ordering::Relaxed);
                            cw.fetch_add(wire_len, Ordering::Relaxed);
                        }
                        if write_frame(&mut send, &ack).await.is_err() {
                            break;
                        }
                    }
                    DataMessage::SmallBatch { header, payload } => {
                        let file_count = header.entries.len() as u64;
                        let raw_len = header.raw_total_len as u64;
                        let wire_len = payload.len() as u64;
                        let is_raw = header.codec == CodecId::Raw;
                        let ack = handle_small_batch(&base, header, payload, &gov).await;
                        if matches!(ack, DataMessage::Ack { ok: true, .. }) {
                            st.files_received.fetch_add(file_count, Ordering::Relaxed);
                            st.raw_bytes_received.fetch_add(raw_len, Ordering::Relaxed);
                            st.wire_bytes_received.fetch_add(wire_len, Ordering::Relaxed);
                            if is_raw {
                                st.raw_frames.fetch_add(1, Ordering::Relaxed);
                            } else {
                                st.compressed_frames.fetch_add(1, Ordering::Relaxed);
                            }
                            cf.fetch_add(file_count, Ordering::Relaxed);
                            cr.fetch_add(raw_len, Ordering::Relaxed);
                            cw.fetch_add(wire_len, Ordering::Relaxed);
                        }
                        if write_frame(&mut send, &ack).await.is_err() {
                            break;
                        }
                    }
                    DataMessage::FileClose {
                        file_id,
                        mtime_secs,
                        mode,
                        preserve_meta,
                    } => {
                        let path_opt = files.lock().await.remove(&file_id);
                        if preserve_meta {
                            if let Some(p) = path_opt {
                                let _ = apply_metadata(&p, mtime_secs, mode);
                            }
                        }
                        st.files_received.fetch_add(1, Ordering::Relaxed);
                        cf.fetch_add(1, Ordering::Relaxed);
                        let _ = write_frame(
                            &mut send,
                            &DataMessage::Ack {
                                ok: true,
                                error: None,
                                bytes_released: 0,
                                chunks_released: 0,
                            },
                        )
                        .await;
                    }
                    DataMessage::BatchDone => {
                        let _ = write_frame(
                            &mut send,
                            &DataMessage::Ack {
                                ok: true,
                                error: None,
                                bytes_released: 0,
                                chunks_released: 0,
                            },
                        )
                        .await;
                        break;
                    }
                    _ => {}
                }
            }
        });
    }

    out_task.abort();
    in_task.abort();
    tracing::info!(
        "client disconnected: {} (files={}, skipped={}, raw_bytes={}, wire_bytes={}, elapsed={:.1}s)",
        peer,
        conn_files.load(Ordering::Relaxed),
        conn_skipped.load(Ordering::Relaxed),
        conn_raw.load(Ordering::Relaxed),
        conn_wire.load(Ordering::Relaxed),
        conn_start.elapsed().as_secs_f64(),
    );
    Ok(())
}

async fn handle_file_open(
    base_dir: &Path,
    req: &ehc_core::wire::FileOpenRequest,
    open_files: &Arc<Mutex<HashMap<u64, PathBuf>>>,
) -> FileOpenResponse {
    let target = match safe_join(base_dir, &req.rel_path) {
        Ok(p) => p,
        Err(e) => {
            return FileOpenResponse {
                file_id: req.file_id,
                skip_unchanged: false,
                error: Some(e.to_string()),
            };
        }
    };

    if req.sync_check {
        if let Ok(meta) = std::fs::metadata(&target) {
            let (mtime, _) = read_meta_mtime_mode(&meta);
            if meta.len() == req.total_size && mtime == req.mtime_secs {
                return FileOpenResponse {
                    file_id: req.file_id,
                    skip_unchanged: true,
                    error: None,
                };
            }
        }
    }

    let t_clone = target.clone();
    let total_size = req.total_size;
    let init_res = tokio::task::spawn_blocking(move || -> std::io::Result<()> {
        if let Some(parent) = t_clone.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let f = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&t_clone)?;
        preallocate_file(&f, total_size)?;
        Ok(())
    })
    .await;

    match init_res {
        Ok(Ok(())) => {
            open_files.lock().await.insert(req.file_id, target);
            FileOpenResponse {
                file_id: req.file_id,
                skip_unchanged: false,
                error: None,
            }
        }
        Ok(Err(e)) => FileOpenResponse {
            file_id: req.file_id,
            skip_unchanged: false,
            error: Some(e.to_string()),
        },
        Err(e) => FileOpenResponse {
            file_id: req.file_id,
            skip_unchanged: false,
            error: Some(e.to_string()),
        },
    }
}

async fn handle_chunk(
    header: ehc_core::wire::ChunkHeader,
    payload: Vec<u8>,
    open_files: &Arc<Mutex<HashMap<u64, PathBuf>>>,
    governor: &Arc<ResourceGovernor>,
) -> DataMessage {
    let raw_len = header.raw_len as usize;
    let wire_len = payload.len() as u64;
    let Some(dst_path) = open_files.lock().await.get(&header.file_id).cloned() else {
        return DataMessage::Ack {
            ok: false,
            error: Some("unknown file_id".to_string()),
            bytes_released: wire_len,
            chunks_released: 1,
        };
    };

    // Acquire slab guard for server RAM discipline
    let _slab = governor.slab_pool.acquire().await;
    governor.wait_if_paused().await;

    // Offload authoritative decompression + BLAKE3 verification to bounded Rayon CPU pool
    let codec = header.codec;
    let expected_hash = header.blake3_hash;
    let decoded_res = governor
        .cpu
        .spawn_async(move || -> Result<Vec<u8>, String> {
            let raw = decode_payload(codec, &payload, raw_len).map_err(|e| e.to_string())?;
            let actual_hash = blake3_hash(&raw);
            if actual_hash != expected_hash {
                return Err("chunk BLAKE3 hash mismatch".to_string());
            }
            Ok(raw)
        })
        .await;

    let raw_bytes = match decoded_res {
        Ok(b) => b,
        Err(e) => {
            return DataMessage::Ack {
                ok: false,
                error: Some(e),
                bytes_released: wire_len,
                chunks_released: 1,
            };
        }
    };

    governor.bandwidth.acquire(raw_bytes.len() as u64).await;

    let offset = header.byte_offset;
    let write_res = tokio::task::spawn_blocking(move || -> std::io::Result<()> {
        let mut f = OpenOptions::new().write(true).open(&dst_path)?;
        f.seek(SeekFrom::Start(offset))?;
        f.write_all(&raw_bytes)?;
        Ok(())
    })
    .await;

    match write_res {
        Ok(Ok(())) => DataMessage::Ack {
            ok: true,
            error: None,
            bytes_released: wire_len,
            chunks_released: 1,
        },
        Ok(Err(e)) => DataMessage::Ack {
            ok: false,
            error: Some(e.to_string()),
            bytes_released: wire_len,
            chunks_released: 1,
        },
        Err(e) => DataMessage::Ack {
            ok: false,
            error: Some(e.to_string()),
            bytes_released: wire_len,
            chunks_released: 1,
        },
    }
}

async fn handle_small_batch(
    base_dir: &Path,
    header: ehc_core::wire::SmallBatchHeader,
    payload: Vec<u8>,
    governor: &Arc<ResourceGovernor>,
) -> DataMessage {
    let wire_len = payload.len() as u64;
    let _slab = governor.slab_pool.acquire().await;
    governor.wait_if_paused().await;

    let codec = header.codec;
    let expected_total = header.raw_total_len as usize;
    let entries = header.entries;

    // Offload decompression + per-entry BLAKE3 verification to Rayon CPU pool
    let decoded_res = governor
        .cpu
        .spawn_async(
            move || -> Result<(Vec<u8>, Vec<ehc_core::wire::SmallBatchEntry>), String> {
                let raw =
                    decode_payload(codec, &payload, expected_total).map_err(|e| e.to_string())?;
                let mut offset = 0usize;
                for entry in &entries {
                    let end = offset + entry.raw_len as usize;
                    if end > raw.len() {
                        return Err("small batch truncated".to_string());
                    }
                    if blake3_hash(&raw[offset..end]) != entry.blake3_hash {
                        return Err(format!("BLAKE3 mismatch for {}", entry.rel_path));
                    }
                    offset = end;
                }
                Ok((raw, entries))
            },
        )
        .await;

    let (raw, entries) = match decoded_res {
        Ok(v) => v,
        Err(e) => {
            return DataMessage::Ack {
                ok: false,
                error: Some(e),
                bytes_released: wire_len,
                chunks_released: 1,
            };
        }
    };

    governor.bandwidth.acquire(raw.len() as u64).await;

    let base = base_dir.to_path_buf();
    let write_res = tokio::task::spawn_blocking(move || -> Result<(), String> {
        let mut offset = 0usize;
        for entry in entries {
            let end = offset + entry.raw_len as usize;
            let dst = safe_join(&base, &entry.rel_path).map_err(|e| e.to_string())?;
            if let Some(parent) = dst.parent() {
                std::fs::create_dir_all(parent).map_err(|e| e.to_string())?;
            }
            std::fs::write(&dst, &raw[offset..end]).map_err(|e| e.to_string())?;
            offset = end;
        }
        Ok(())
    })
    .await;

    match write_res {
        Ok(Ok(())) => DataMessage::Ack {
            ok: true,
            error: None,
            bytes_released: wire_len,
            chunks_released: 1,
        },
        Ok(Err(e)) => DataMessage::Ack {
            ok: false,
            error: Some(e),
            bytes_released: wire_len,
            chunks_released: 1,
        },
        Err(e) => DataMessage::Ack {
            ok: false,
            error: Some(e.to_string()),
            bytes_released: wire_len,
            chunks_released: 1,
        },
    }
}

/// Safely join a relative path under `root`, rejecting any `..` traversal.
fn safe_join(root: &Path, rel: &str) -> Result<PathBuf, NetError> {
    let mut out = root.to_path_buf();
    for comp in Path::new(rel).components() {
        match comp {
            Component::Normal(part) => out.push(part),
            Component::CurDir => {}
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                return Err(NetError::Protocol(format!(
                    "unsafe path traversal rejected: {}",
                    rel
                )));
            }
        }
    }
    Ok(out)
}
