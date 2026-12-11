use anyhow::{bail, Context, Result};
use clap::{Parser, Subcommand};
use ehc_core::batch::{parse_batch_file, BatchPair};
use ehc_core::config::{CompiledConfig, EhcopyConfig};
use ehc_core::manifest::parse_manifest_file;
use ehc_core::types::{
    parse_byte_size, parse_cpu_percent, parse_speed_bps, ClockInfo, ControlMessage, CopyOptions,
    OperatingMode, RemoteTarget, ResourceLimits, TelemetrySnapshot,
};
use ehc_governor::{ResourceGovernor, ScheduleEvaluator};
use ehc_ipc::{IpcClient, IpcServer};
use ehc_net::{generate_random_token, EhcopyClient, EhcopyServer};
use ehc_storage::StandaloneEngine;
use ehc_tui::run_tui_loop;
use std::io::IsTerminal;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, watch};

#[derive(Parser, Debug)]
#[command(
    name = "ehcopy",
    version,
    about = "eh.Copy — blazing-fast, portable file copy tool with Standalone & Client-Server modes",
    long_about = "eh.Copy (ehcopy) is a zero-install, portable file copy engine in Rust supporting \
Standalone and QUIC+TLS Client-Server modes, Windows-safe batch SRC TRG list files, \
3-tier smart compression, unified Speed/RAM/CPU resource governors, time-window schedules, \
re-ingestible issue manifests, and a live attachable TUI.",
    after_help = "\
EXAMPLES:
  # Standalone local copy with BLAKE3 verification and metadata preservation
  ehcopy copy /data/src /mnt/backup/dst --sync --verify --preserve-meta

  # Start a zero-install QUIC+TLS receiver server (prints one-time pairing token)
  ehcopy serve --listen 0.0.0.0:9000 --root /mnt/backup --max-ram 512M --max-cpu 50%

  # Copy from source to remote server using the pairing token
  ehcopy copy /data/src ehcopy://10.0.0.5:9000/project-a --token EHC-A1B2-C3D4-E5F6

  # Execute a batch file containing multiple SRC TRG pairs (supports Windows quotes)
  ehcopy run --batch jobs.txt --sync --verify --config ehcopy.toml

  # Re-run only failed/locked/renamed items from a generated issue manifest
  ehcopy run --manifest ./.ehcopy-state/ehcopy-issues-20261211-1415.txt

  # Attach live TUI to a running background or Docker session
  ehcopy attach --state /state"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand, Debug)]
enum Commands {
    /// Copy a source file/directory to a local path or `ehcopy://host:port/subpath` server.
    #[command(after_help = "\
EXAMPLES:
  # Local copy with sync (skip unchanged) and BLAKE3 verification
  ehcopy copy /data/src /mnt/backup/dst --sync --verify --preserve-meta

  # Local copy with speed, RAM, and CPU caps
  ehcopy copy /data/src /mnt/backup/dst --max-speed 100MB/s --max-ram 256MB --max-cpu 50%

  # Remote copy to an ehcopy server
  ehcopy copy /data/src ehcopy://10.0.0.5:9000/backup/app --token EHC-1234-5678-9ABC

  # Headless automation with NDJSON telemetry
  ehcopy copy /data/src /mnt/backup/dst --json --state /var/tmp/ehcopy-state")]
    Copy {
        /// Source file or directory path.
        #[arg(value_name = "SRC")]
        src: String,
        /// Destination local path, UNC path, or remote `ehcopy://<HOST>:<PORT>/<SUBPATH>` URL.
        #[arg(value_name = "DST")]
        dst: String,
        /// Skip files that already match size and mtime (plus BLAKE3 hash when --verify is set).
        #[arg(long)]
        sync: bool,
        /// Verify every copied file/chunk end-to-end with BLAKE3 checksums.
        #[arg(long)]
        verify: bool,
        /// Preserve file modification times (mtime) and permissions where supported.
        #[arg(long)]
        preserve_meta: bool,
        /// Follow symlinks instead of recording them as SKIPPED in the issue manifest.
        #[arg(long)]
        dereference_links: bool,
        /// Resume a previously stopped session from `<state_dir>/checkpoint.redb`.
        #[arg(long)]
        resume: bool,
        /// Pairing token required when copying to an `ehcopy://` remote server.
        #[arg(long, value_name = "PSK")]
        token: Option<String>,
        /// Maximum throughput cap (e.g. `50MB/s`, `200MB/s`, or `unlimited`).
        #[arg(long, value_name = "RATE")]
        max_speed: Option<String>,
        /// Hard RAM cap for the Buffer Slab Pool (e.g. `256MB`, `512M`, `1GB`).
        #[arg(long, value_name = "SIZE")]
        max_ram: Option<String>,
        /// Hard CPU utilization cap percentage (e.g. `50%` or `80`).
        #[arg(long, value_name = "PERCENT")]
        max_cpu: Option<String>,
        /// State directory for redb spill index, IPC socket (`ehcopy.sock`), and issue manifests.
        #[arg(long, value_name = "DIR", default_value = "./.ehcopy-state")]
        state: PathBuf,
        /// Optional TOML configuration file defining default limits and time-window schedules.
        #[arg(long, value_name = "FILE")]
        config: Option<PathBuf>,
        /// Emit headless newline-delimited JSON (NDJSON) telemetry instead of launching the TUI.
        #[arg(long)]
        json: bool,
        /// Disable the interactive TUI even when attached to a TTY.
        #[arg(long)]
        no_tui: bool,
    },
    /// Run a zero-install QUIC + TLS 1.3 receiver server.
    #[command(after_help = "\
EXAMPLES:
  # Start server with auto-generated one-time pairing token
  ehcopy serve --listen 0.0.0.0:9000 --root /mnt/backup

  # Start server with explicit token, hard local safety ceilings, and custom state dir
  ehcopy serve --listen 0.0.0.0:9000 --root /mnt/backup \\
    --token MY-SECRET-TOKEN --max-ram 512M --max-cpu 50% --state /state")]
    Serve {
        /// UDP address and port to bind the QUIC listener on.
        #[arg(long, value_name = "ADDR:PORT", default_value = "0.0.0.0:9000")]
        listen: SocketAddr,
        /// Root target directory under which all client transfers are stored.
        #[arg(long, value_name = "DIR")]
        root: PathBuf,
        /// Pre-shared pairing token (if omitted, a random one-time token is generated and printed).
        #[arg(long, value_name = "PSK")]
        token: Option<String>,
        /// Hard local throughput cap (e.g. `200MB/s` or `unlimited`).
        #[arg(long, value_name = "RATE")]
        max_speed: Option<String>,
        /// Hard local RAM ceiling remote peers cannot exceed (e.g. `512M`, `1GB`).
        #[arg(long, value_name = "SIZE")]
        max_ram: Option<String>,
        /// Hard local CPU ceiling remote peers cannot exceed (e.g. `50%`).
        #[arg(long, value_name = "PERCENT")]
        max_cpu: Option<String>,
        /// State directory for the local IPC socket (`ehcopy.sock`) used by `ehcopy attach`.
        #[arg(long, value_name = "DIR", default_value = "./.ehcopy-state")]
        state: PathBuf,
        /// Optional TOML configuration file defining default limits and time-window schedules.
        #[arg(long, value_name = "FILE")]
        config: Option<PathBuf>,
        /// Emit server startup metadata as JSON.
        #[arg(long)]
        json: bool,
    },
    /// Execute a multi-pair `--batch` SRC TRG list file or re-ingest an issue `--manifest`.
    #[command(after_help = "\
EXAMPLES:
  # Run a batch file with local and/or remote SRC TRG pairs
  ehcopy run --batch jobs.txt --sync --verify --config ehcopy.toml

  # Run a batch file containing `ehcopy://` targets
  ehcopy run --batch jobs.txt --token EHC-1234-5678-9ABC --state /state

  # Retry or apply edited destination paths from a generated issue manifest
  ehcopy run --manifest ./.ehcopy-state/ehcopy-issues-20261211-1415.txt --sync")]
    Run {
        /// Plain-text file containing `SRC TRG` pairs (Windows-safe quotes, `#` comments).
        #[arg(long, value_name = "FILE", conflicts_with = "manifest")]
        batch: Option<PathBuf>,
        /// Re-ingestible TSV issue manifest generated by a previous ehcopy session.
        #[arg(long, value_name = "FILE", conflicts_with = "batch")]
        manifest: Option<PathBuf>,
        /// Pairing token used for any `ehcopy://` remote destinations in the batch/manifest.
        #[arg(long, value_name = "PSK")]
        token: Option<String>,
        /// Skip files that already match size and mtime (plus BLAKE3 hash when --verify is set).
        #[arg(long)]
        sync: bool,
        /// Verify every copied file/chunk end-to-end with BLAKE3 checksums.
        #[arg(long)]
        verify: bool,
        /// Preserve file modification times (mtime) and permissions where supported.
        #[arg(long)]
        preserve_meta: bool,
        /// Follow symlinks instead of recording them as SKIPPED in the issue manifest.
        #[arg(long)]
        dereference_links: bool,
        /// Resume a previously stopped session from `<state_dir>/checkpoint.redb`.
        #[arg(long)]
        resume: bool,
        /// Maximum throughput cap (e.g. `50MB/s`, `200MB/s`, or `unlimited`).
        #[arg(long, value_name = "RATE")]
        max_speed: Option<String>,
        /// Hard RAM cap for the Buffer Slab Pool (e.g. `256MB`, `512M`, `1GB`).
        #[arg(long, value_name = "SIZE")]
        max_ram: Option<String>,
        /// Hard CPU utilization cap percentage (e.g. `50%` or `80`).
        #[arg(long, value_name = "PERCENT")]
        max_cpu: Option<String>,
        /// State directory for redb spill index, IPC socket, and generated issue manifests.
        #[arg(long, value_name = "DIR", default_value = "./.ehcopy-state")]
        state: PathBuf,
        /// Optional TOML configuration file defining default limits and time-window schedules.
        #[arg(long, value_name = "FILE")]
        config: Option<PathBuf>,
        /// Emit headless newline-delimited JSON (NDJSON) telemetry instead of launching the TUI.
        #[arg(long)]
        json: bool,
        /// Disable the interactive TUI even when attached to a TTY.
        #[arg(long)]
        no_tui: bool,
    },
    /// Attach live TUI (or `--json` stream) to a running local/container ehcopy session.
    #[command(after_help = "\
EXAMPLES:
  # Attach live interactive TUI to a running session
  ehcopy attach --state /state

  # Stream live NDJSON telemetry from a running background server or copy job
  ehcopy attach --state /state --json")]
    Attach {
        /// State directory containing the active IPC socket (`ehcopy.sock` on Linux, Named Pipe on Windows).
        #[arg(long, value_name = "DIR", default_value = "./.ehcopy-state")]
        state: PathBuf,
        /// Stream newline-delimited JSON (NDJSON) telemetry to stdout instead of opening the TUI.
        #[arg(long)]
        json: bool,
    },
}

fn load_config(config_path: Option<&Path>) -> Result<CompiledConfig> {
    if let Some(p) = config_path {
        let raw = EhcopyConfig::from_file(p)
            .with_context(|| format!("failed to load config {}", p.display()))?;
        Ok(raw.compile()?)
    } else {
        Ok(CompiledConfig::default())
    }
}

fn resolve_limits(
    cfg: &CompiledConfig,
    max_speed: Option<&str>,
    max_ram: Option<&str>,
    max_cpu: Option<&str>,
) -> Result<(ResourceLimits, Option<ResourceLimits>)> {
    let now = ClockInfo::now_local();
    let mut initial = ScheduleEvaluator::evaluate(cfg, now, now).limits;
    let mut explicit_ceiling = ResourceLimits {
        max_speed_bps: None,
        max_ram_bytes: u64::MAX,
        max_cpu_percent: 100,
    };
    let mut has_ceiling = false;

    if let Some(s) = max_speed {
        let bps = parse_speed_bps(s)?;
        initial.max_speed_bps = bps;
        explicit_ceiling.max_speed_bps = bps;
        has_ceiling = true;
    }
    if let Some(r) = max_ram {
        let bytes = parse_byte_size(r)?;
        initial.max_ram_bytes = bytes;
        explicit_ceiling.max_ram_bytes = bytes;
        has_ceiling = true;
    }
    if let Some(c) = max_cpu {
        let pct = parse_cpu_percent(c)?;
        initial.max_cpu_percent = pct;
        explicit_ceiling.max_cpu_percent = pct;
        has_ceiling = true;
    }

    Ok((initial, has_ceiling.then_some(explicit_ceiling)))
}

fn spawn_control_loop(
    gov: Arc<ResourceGovernor>,
    stop_flag: Arc<AtomicBool>,
    mut cmd_rx: mpsc::Receiver<ControlMessage>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {
                    stop_flag.store(true, Ordering::SeqCst);
                    break;
                }
                msg = cmd_rx.recv() => {
                    match msg {
                        Some(ControlMessage::SetLimits(lim)) => {
                            gov.apply_limits(lim);
                        }
                        Some(ControlMessage::Pause) => gov.set_paused(true),
                        Some(ControlMessage::Resume) => gov.set_paused(false),
                        Some(ControlMessage::Shutdown) => {
                            stop_flag.store(true, Ordering::SeqCst);
                            break;
                        }
                        None => break,
                        _ => {}
                    }
                }
            }
        }
    })
}

fn spawn_json_printer(
    mut telemetry_rx: watch::Receiver<TelemetrySnapshot>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            let snap = telemetry_rx.borrow().clone();
            if let Ok(line) = serde_json::to_string(&snap) {
                println!("{}", line);
            }
            if snap.finished {
                break;
            }
            if telemetry_rx.changed().await.is_err() {
                break;
            }
        }
    })
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_writer(std::io::stderr)
        .init();

    let cli = Cli::parse();

    match cli.command {
        Commands::Copy {
            src,
            dst,
            sync,
            verify,
            preserve_meta,
            dereference_links,
            resume,
            token,
            max_speed,
            max_ram,
            max_cpu,
            state,
            config,
            json,
            no_tui,
        } => {
            let cfg = load_config(config.as_deref())?;
            let (initial_limits, ceiling) = resolve_limits(
                &cfg,
                max_speed.as_deref(),
                max_ram.as_deref(),
                max_cpu.as_deref(),
            )?;
            let gov = ResourceGovernor::new(initial_limits, ceiling, 2 * 1024 * 1024);
            let opts = CopyOptions {
                sync,
                verify,
                preserve_meta,
                dereference_links,
                resume,
                ..CopyOptions::default()
            };
            let stop_flag = Arc::new(AtomicBool::new(false));

            if RemoteTarget::is_remote(&dst) {
                let remote = RemoteTarget::parse(&dst)?;
                let tok =
                    token.context("--token is required when copying to ehcopy:// remote target")?;
                let stop_sig = Arc::clone(&stop_flag);
                tokio::spawn(async move {
                    if tokio::signal::ctrl_c().await.is_ok() {
                        stop_sig.store(true, Ordering::SeqCst);
                    }
                });
                let client = EhcopyClient::connect(&remote, &tok, Arc::clone(&gov)).await?;
                let stats = client
                    .copy_path_cancellable(Path::new(&src), &state, &opts, Arc::clone(&stop_flag))
                    .await?;
                client.close();
                if json {
                    println!(
                        "{}",
                        serde_json::json!({
                            "mode": "CLIENT-SERVER",
                            "files_transferred": stats.files_transferred,
                            "files_skipped_unchanged": stats.files_skipped_unchanged,
                            "files_skipped_resumed": stats.files_skipped_resumed,
                            "raw_bytes": stats.raw_bytes,
                            "wire_bytes": stats.wire_bytes,
                            "stopped": stats.stopped,
                            "finished": true,
                        })
                    );
                } else if stats.stopped {
                    println!(
                        "Stopped cleanly: {} files transferred ({} resumed). Re-run with --resume --state {} to continue.",
                        stats.files_transferred,
                        stats.files_skipped_resumed,
                        state.display()
                    );
                } else {
                    println!(
                        "Completed: {} files ({} resumed, {} raw bytes, {} wire bytes)",
                        stats.files_transferred,
                        stats.files_skipped_resumed,
                        stats.raw_bytes,
                        stats.wire_bytes
                    );
                }
                return Ok(());
            }

            let (tel_tx, tel_rx) = watch::channel(TelemetrySnapshot::default());
            let (cmd_tx, cmd_rx) = mpsc::channel(32);
            let _ipc = IpcServer::start(&state, tel_rx.clone(), cmd_tx.clone()).ok();
            let _ctrl = spawn_control_loop(Arc::clone(&gov), Arc::clone(&stop_flag), cmd_rx);

            let use_tui = !json && !no_tui && std::io::stdout().is_terminal();
            let json_task = if json {
                Some(spawn_json_printer(tel_rx.clone()))
            } else {
                None
            };
            let tui_task = if use_tui {
                let rx = tel_rx.clone();
                let tx = cmd_tx.clone();
                Some(tokio::spawn(async move {
                    let _ = run_tui_loop(rx, tx, true).await;
                }))
            } else {
                None
            };

            let engine = StandaloneEngine::new(Arc::clone(&gov), opts, state.clone(), Some(tel_tx))
                .with_stop_flag(stop_flag);
            let report = engine.copy_single(Path::new(&src), Path::new(&dst)).await?;

            if let Some(t) = tui_task {
                let _ = t.await;
            }
            if let Some(j) = json_task {
                let _ = j.await;
            }

            if !json {
                if report.stopped {
                    println!(
                        "Stopped cleanly: {} files copied ({} resumed), {} bytes. Re-run with --resume --state {} to continue.",
                        report.files_copied,
                        report.files_skipped_resumed,
                        report.bytes_copied,
                        state.display()
                    );
                } else {
                    println!(
                        "Done: {} files copied ({} skipped unchanged, {} resumed), {} bytes, {} issues",
                        report.files_copied,
                        report.files_skipped_unchanged,
                        report.files_skipped_resumed,
                        report.bytes_copied,
                        report.issues.len()
                    );
                }
                if let Some(mp) = report.manifest_path {
                    println!("Issue manifest written to: {}", mp.display());
                }
            }
        }

        Commands::Serve {
            listen,
            root,
            token,
            max_speed,
            max_ram,
            max_cpu,
            state,
            config,
            json,
        } => {
            let cfg = load_config(config.as_deref())?;
            let (initial_limits, ceiling) = resolve_limits(
                &cfg,
                max_speed.as_deref(),
                max_ram.as_deref(),
                max_cpu.as_deref(),
            )?;
            let gov = ResourceGovernor::new(initial_limits, ceiling, 2 * 1024 * 1024);
            let tok = token.unwrap_or_else(generate_random_token);

            let server =
                EhcopyServer::start(listen, root.clone(), tok.clone(), Arc::clone(&gov)).await?;
            let (tel_tx, tel_rx) = watch::channel(TelemetrySnapshot {
                mode: OperatingMode::ClientServer,
                active_limits: gov.active_limits(),
                ..TelemetrySnapshot::default()
            });
            let (cmd_tx, mut cmd_rx) = mpsc::channel(32);
            let _ipc = IpcServer::start(&state, tel_rx, cmd_tx)?;

            if json {
                println!(
                    "{}",
                    serde_json::json!({
                        "event": "server_started",
                        "listen": server.local_addr.to_string(),
                        "root": root.display().to_string(),
                        "token": tok,
                    })
                );
            } else {
                println!("eh.Copy server listening on {}", server.local_addr);
                println!("Root directory: {}", root.display());
                println!("Pairing token:  {}", tok);
                println!("Attach live TUI: ehcopy attach --state {}", state.display());
            }

            // Periodic telemetry heartbeat + IPC command forwarding
            let gov_hb = Arc::clone(&gov);
            let hb_task = tokio::spawn(async move {
                let mut interval = tokio::time::interval(Duration::from_millis(250));
                loop {
                    interval.tick().await;
                    let now = ClockInfo::now_local();
                    let _ = tel_tx.send(TelemetrySnapshot {
                        mode: OperatingMode::ClientServer,
                        source_clock: now,
                        target_clock: now,
                        active_limits: gov_hb.active_limits(),
                        ram_used_bytes: gov_hb.slab_pool.in_use_bytes(),
                        cpu_percent: gov_hb.cpu.max_cpu_percent(),
                        paused: gov_hb.is_paused(),
                        ..TelemetrySnapshot::default()
                    });
                }
            });

            loop {
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => {
                        break;
                    }
                    Some(msg) = cmd_rx.recv() => {
                        match msg {
                            ControlMessage::SetLimits(lim) => {
                                let eff = gov.apply_limits(lim);
                                server.push_limits(eff);
                            }
                            ControlMessage::Pause => gov.set_paused(true),
                            ControlMessage::Resume => gov.set_paused(false),
                            ControlMessage::Shutdown => break,
                            _ => {}
                        }
                    }
                }
            }

            hb_task.abort();
            server.shutdown();
        }

        Commands::Run {
            batch,
            manifest,
            token,
            sync,
            verify,
            preserve_meta,
            dereference_links,
            resume,
            max_speed,
            max_ram,
            max_cpu,
            state,
            config,
            json,
            no_tui,
        } => {
            let cfg = load_config(config.as_deref())?;
            let (initial_limits, ceiling) = resolve_limits(
                &cfg,
                max_speed.as_deref(),
                max_ram.as_deref(),
                max_cpu.as_deref(),
            )?;
            let gov = ResourceGovernor::new(initial_limits, ceiling, 2 * 1024 * 1024);
            let opts = CopyOptions {
                sync,
                verify,
                preserve_meta,
                dereference_links,
                resume,
                ..CopyOptions::default()
            };
            let stop_flag = Arc::new(AtomicBool::new(false));

            let (mode, all_pairs, initial_issues) = if let Some(batch_path) = batch {
                let parsed = parse_batch_file(&batch_path)?;
                (OperatingMode::Batch, parsed.pairs, parsed.issues)
            } else if let Some(manifest_path) = manifest {
                let parsed = parse_manifest_file(&manifest_path)?;
                let pairs: Vec<BatchPair> = parsed
                    .records
                    .into_iter()
                    .enumerate()
                    .map(|(i, r)| BatchPair {
                        line_number: i + 1,
                        src: r.src,
                        dst: r.dst,
                    })
                    .collect();
                (OperatingMode::Manifest, pairs, Vec::new())
            } else {
                bail!("either --batch <FILE> or --manifest <FILE> must be provided");
            };

            let (remote_pairs, local_pairs): (Vec<_>, Vec<_>) = all_pairs
                .into_iter()
                .partition(|p| RemoteTarget::is_remote(&p.dst));

            // Execute local pairs via StandaloneEngine
            if !local_pairs.is_empty() || !initial_issues.is_empty() {
                let (tel_tx, tel_rx) = watch::channel(TelemetrySnapshot::default());
                let (cmd_tx, cmd_rx) = mpsc::channel(32);
                let _ipc = IpcServer::start(&state, tel_rx.clone(), cmd_tx.clone()).ok();
                let _ctrl = spawn_control_loop(Arc::clone(&gov), Arc::clone(&stop_flag), cmd_rx);

                let use_tui = !json && !no_tui && std::io::stdout().is_terminal();
                let json_task = if json {
                    Some(spawn_json_printer(tel_rx.clone()))
                } else {
                    None
                };
                let tui_task = if use_tui {
                    let rx = tel_rx.clone();
                    let tx = cmd_tx.clone();
                    Some(tokio::spawn(async move {
                        let _ = run_tui_loop(rx, tx, true).await;
                    }))
                } else {
                    None
                };

                let engine = StandaloneEngine::new(
                    Arc::clone(&gov),
                    opts.clone(),
                    state.clone(),
                    Some(tel_tx),
                )
                .with_stop_flag(Arc::clone(&stop_flag));
                let report = engine.run_pairs(mode, &local_pairs, initial_issues).await?;

                if let Some(t) = tui_task {
                    let _ = t.await;
                }
                if let Some(j) = json_task {
                    let _ = j.await;
                }

                if !json {
                    println!(
                        "Local batch done: {} files copied, {} bytes, {} issues",
                        report.files_copied,
                        report.bytes_copied,
                        report.issues.len()
                    );
                    if let Some(mp) = report.manifest_path {
                        println!("Issue manifest written to: {}", mp.display());
                    }
                }
            }

            // Execute remote `ehcopy://` pairs via EhcopyClient
            if !remote_pairs.is_empty() {
                let tok =
                    token.context("--token is required for ehcopy:// targets in batch/manifest")?;
                for pair in remote_pairs {
                    let target = RemoteTarget::parse(&pair.dst)?;
                    let client = EhcopyClient::connect(&target, &tok, Arc::clone(&gov)).await?;
                    let stats = client
                        .copy_path(Path::new(&pair.src), &state, &opts)
                        .await?;
                    client.close();
                    if !json {
                        println!(
                            "Remote pair {}: {} files ({} raw bytes, {} wire bytes)",
                            pair.line_number,
                            stats.files_transferred,
                            stats.raw_bytes,
                            stats.wire_bytes
                        );
                    }
                }
            }
        }

        Commands::Attach { state, json } => {
            let mut client = IpcClient::connect(&state).await.with_context(|| {
                format!(
                    "failed to connect to ehcopy IPC in {} (is an ehcopy job or server running?)",
                    state.display()
                )
            })?;

            if json {
                while let Some(msg) = client.recv().await? {
                    if let ControlMessage::Telemetry(snap) = msg {
                        println!("{}", serde_json::to_string(&*snap)?);
                        if snap.finished {
                            break;
                        }
                    }
                }
                return Ok(());
            }

            let (tel_tx, tel_rx) = watch::channel(TelemetrySnapshot::default());
            let (cmd_tx, mut cmd_rx) = mpsc::channel::<ControlMessage>(32);

            let bridge = tokio::spawn(async move {
                loop {
                    tokio::select! {
                        recv_res = client.recv() => {
                            match recv_res {
                                Ok(Some(ControlMessage::Telemetry(snap))) => {
                                    let _ = tel_tx.send(*snap);
                                }
                                Ok(None) | Err(_) => break,
                                _ => {}
                            }
                        }
                        Some(cmd) = cmd_rx.recv() => {
                            if client.send(&cmd).await.is_err() {
                                break;
                            }
                        }
                    }
                }
            });

            run_tui_loop(tel_rx, cmd_tx, false).await?;
            bridge.abort();
        }
    }

    Ok(())
}
