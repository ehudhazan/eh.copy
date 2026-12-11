use crate::framing::{read_frame, write_frame};
use crate::tls::{compute_auth_tag, make_client_config, random_bytes};
use crate::NetError;
use ehc_codec::{blake3_hash, encode_small_batch, AdaptiveFileCodec};
use ehc_core::types::{
    ClockInfo, CodecId, ControlMessage, CopyOptions, RemoteTarget, ResourceLimits,
};
use ehc_core::wire::{
    ChunkHeader, DataMessage, FileOpenRequest, HandshakeRequest, HandshakeResponse,
    SmallBatchEntry, SmallBatchHeader,
};
use ehc_governor::ResourceGovernor;
use ehc_storage::index::{FileEntry, ScanIndex};
use ehc_storage::walker::scan_pair;
use quinn::Endpoint;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::net::{SocketAddr, ToSocketAddrs};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tokio::sync::{Mutex, Notify};

#[derive(Debug, Clone, Default)]
pub struct ClientTransferStats {
    pub files_transferred: u64,
    pub files_skipped_unchanged: u64,
    pub raw_bytes: u64,
    pub wire_bytes: u64,
    pub raw_frames: u64,
    pub compressed_frames: u64,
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

    /// Copy a local file or directory tree to the connected remote server using Dual Lanes
    /// and 3-Tier Smart Compression.
    pub async fn copy_path(
        &self,
        src: &Path,
        state_dir: &Path,
        options: &CopyOptions,
    ) -> Result<ClientTransferStats, NetError> {
        let mut index = ScanIndex::new(state_dir, options.spill_threshold);
        let mut issues = Vec::new();
        scan_pair(0, src, Path::new(""), options, &mut index, &mut issues)?;

        let total = index.len();
        let mut small_compressible: Vec<FileEntry> = Vec::new();
        let mut small_incompressible: Vec<FileEntry> = Vec::new();
        let mut large_files: Vec<FileEntry> = Vec::new();

        let mut cursor = 0u64;
        while cursor < total {
            let entries = index.read_range(cursor, 1024)?;
            cursor += entries.len() as u64;
            for e in entries {
                if e.size < options.small_file_threshold {
                    if e.compressible_hint {
                        small_compressible.push(e);
                    } else {
                        small_incompressible.push(e);
                    }
                } else {
                    large_files.push(e);
                }
            }
        }

        let stats = Arc::new(Mutex::new(ClientTransferStats::default()));

        // 1. Small-File Lane: micro-batches (compressible -> Zstd, incompressible -> RAW)
        self.send_small_lane(small_compressible, true, &stats)
            .await?;
        self.send_small_lane(small_incompressible, false, &stats)
            .await?;

        // 2. Large-File Lane: parallel chunked streams with 3-tier adaptive codec
        let next_file_id = Arc::new(AtomicU64::new(1));
        for entry in large_files {
            let file_id = next_file_id.fetch_add(1, Ordering::Relaxed);
            self.send_large_file(file_id, &entry, options, &stats)
                .await?;
        }

        let final_stats = stats.lock().await.clone();
        Ok(final_stats)
    }

    async fn send_small_lane(
        &self,
        entries: Vec<FileEntry>,
        compressible: bool,
        stats: &Arc<Mutex<ClientTransferStats>>,
    ) -> Result<(), NetError> {
        if entries.is_empty() {
            return Ok(());
        }
        const MAX_BATCH_BYTES: usize = 2 * 1024 * 1024;
        const MAX_BATCH_FILES: usize = 500;

        let (mut send, mut recv) = self.conn.open_bi().await?;
        let mut batch_meta: Vec<SmallBatchEntry> = Vec::new();
        let mut batch_raw: Vec<u8> = Vec::new();

        for entry in entries {
            self.governor.wait_if_paused().await;
            let data = tokio::task::spawn_blocking(move || std::fs::read(&entry.src_path))
                .await
                .map_err(|e| NetError::Protocol(e.to_string()))??;
            let data_for_hash = data.clone();
            let hash = self
                .governor
                .cpu
                .spawn_async(move || blake3_hash(&data_for_hash))
                .await;

            if !batch_meta.is_empty()
                && (batch_raw.len() + data.len() > MAX_BATCH_BYTES
                    || batch_meta.len() >= MAX_BATCH_FILES)
            {
                self.flush_small_batch(
                    &mut send,
                    &mut recv,
                    &mut batch_meta,
                    &mut batch_raw,
                    compressible,
                    stats,
                )
                .await?;
            }

            batch_raw.extend_from_slice(&data);
            batch_meta.push(SmallBatchEntry {
                rel_path: entry.rel_path,
                raw_len: data.len() as u32,
                mtime_secs: entry.mtime_secs,
                mode: entry.mode,
                blake3_hash: hash,
            });
        }

        if !batch_meta.is_empty() {
            self.flush_small_batch(
                &mut send,
                &mut recv,
                &mut batch_meta,
                &mut batch_raw,
                compressible,
                stats,
            )
            .await?;
        }

        write_frame(&mut send, &DataMessage::BatchDone).await?;
        let _ = read_frame::<DataMessage>(&mut recv).await?;
        Ok(())
    }

    async fn flush_small_batch(
        &self,
        send: &mut quinn::SendStream,
        recv: &mut quinn::RecvStream,
        batch_meta: &mut Vec<SmallBatchEntry>,
        batch_raw: &mut Vec<u8>,
        compressible: bool,
        stats: &Arc<Mutex<ClientTransferStats>>,
    ) -> Result<(), NetError> {
        let entries = std::mem::take(batch_meta);
        let raw = std::mem::take(batch_raw);
        let raw_len = raw.len() as u32;
        let file_count = entries.len() as u64;

        let (codec, wire_payload) = self
            .governor
            .cpu
            .spawn_async(move || encode_small_batch(&raw, compressible))
            .await;

        let wire_len = wire_payload.len() as u32;
        self.credits.acquire(wire_len as u64).await;
        self.governor.bandwidth.acquire(wire_len as u64).await;

        write_frame(
            send,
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

        match read_frame::<DataMessage>(recv).await? {
            Some(DataMessage::Ack {
                ok: true,
                bytes_released,
                chunks_released,
                ..
            }) => {
                self.credits
                    .release(bytes_released.max(wire_len as u64), chunks_released.max(1))
                    .await;
                let mut st = stats.lock().await;
                st.files_transferred += file_count;
                st.raw_bytes += raw_len as u64;
                st.wire_bytes += wire_len as u64;
                if codec == CodecId::Raw {
                    st.raw_frames += 1;
                } else {
                    st.compressed_frames += 1;
                }
                Ok(())
            }
            Some(DataMessage::Ack { error, .. }) => Err(NetError::Protocol(
                error.unwrap_or_else(|| "small batch rejected".to_string()),
            )),
            _ => Err(NetError::Protocol("missing small batch ack".to_string())),
        }
    }

    async fn send_large_file(
        &self,
        file_id: u64,
        entry: &FileEntry,
        options: &CopyOptions,
        stats: &Arc<Mutex<ClientTransferStats>>,
    ) -> Result<(), NetError> {
        let (mut send, mut recv) = self.conn.open_bi().await?;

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
                    stats.lock().await.files_skipped_unchanged += 1;
                    write_frame(&mut send, &DataMessage::BatchDone).await?;
                    let _ = read_frame::<DataMessage>(&mut recv).await?;
                    return Ok(());
                }
            }
            _ => return Err(NetError::Protocol("missing FileOpenAck".to_string())),
        }

        let mut adaptive = AdaptiveFileCodec::for_path(&entry.src_path, CodecId::Lz4);
        let chunk_size = options.chunk_size.min(self.governor.slab_pool.slab_size());
        let mut offset = 0u64;

        while offset < entry.size {
            self.governor.wait_if_paused().await;
            let _slab = self.governor.slab_pool.acquire().await;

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
            let (codec_used, wire_payload, hash, updated_state) = self
                .governor
                .cpu
                .spawn_async(move || {
                    let h = blake3_hash(&raw_chunk);
                    let (c, wire) = codec_state.encode_chunk(&raw_chunk);
                    (c, wire, h, codec_state)
                })
                .await;
            adaptive = updated_state;

            let wire_len = wire_payload.len() as u32;
            self.credits.acquire(wire_len as u64).await;
            self.governor.bandwidth.acquire(wire_len as u64).await;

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
                    self.credits
                        .release(bytes_released.max(wire_len as u64), chunks_released.max(1))
                        .await;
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
                    return Err(NetError::Protocol(
                        error.unwrap_or_else(|| "chunk rejected".to_string()),
                    ));
                }
                _ => return Err(NetError::Protocol("missing chunk ack".to_string())),
            }

            offset += raw_len as u64;
        }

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
        Ok(())
    }

    pub fn close(&self) {
        self.conn.close(0u32.into(), b"client done");
    }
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

        let stats = client
            .copy_path(&src_dir, &state_dir, &CopyOptions::default())
            .await
            .unwrap();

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

        client.close();
        server.shutdown();
    }
}
