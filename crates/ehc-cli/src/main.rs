use anyhow::{bail, Context, Result};
use clap::{Parser, Subcommand};
use ehc_core::batch::{parse_batch_file, BatchPair};
use ehc_core::config::{CompiledConfig, EhcopyConfig};
use ehc_core::manifest::parse_manifest_file;
use ehc_core::types::{
    parse_byte_size, parse_cpu_percent, parse_speed_bps, ClockInfo, ControlMessage, CopyOptions,
    NodeRole, OperatingMode, RemoteTarget, ResourceLimits, S3Target, TelemetrySnapshot,
};
use ehc_governor::{ResourceGovernor, ScheduleEvaluator};
use ehc_ipc::{IpcClient, IpcServer};
use ehc_net::{generate_random_token, EhcopyClient, EhcopyServer};
use ehc_s3::{S3CliOverrides, S3Client, S3ClientConfig, S3UploadEngine};
use ehc_storage::{CheckpointJournal, StandaloneEngine};
use ehc_tui::run_tui_loop;
use std::io::{IsTerminal, Write};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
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

#[derive(clap::Args, Debug, Clone, Default)]
struct S3Args {
    /// AWS region for `s3://` destinations (overrides `AWS_REGION` and `[s3]` config; default: `us-east-1`).
    #[arg(long, value_name = "REGION")]
    s3_region: Option<String>,
    /// Custom S3-compatible endpoint URL (e.g. `http://localhost:9000` for MinIO, or Cloudflare R2 URL).
    #[arg(long, value_name = "URL")]
    s3_endpoint: Option<String>,
    /// AWS profile name from `~/.aws/credentials` and `~/.aws/config` (overrides `AWS_PROFILE`).
    #[arg(long, value_name = "PROFILE")]
    s3_profile: Option<String>,
    /// Force path-style S3 URLs (`endpoint/bucket/key`); enabled automatically when `--s3-endpoint` is set.
    #[arg(long)]
    s3_path_style: bool,
    /// S3 storage class header (e.g. `STANDARD`, `STANDARD_IA`, `GLACIER`, `INTELLIGENT_TIERING`).
    #[arg(long, value_name = "CLASS")]
    s3_storage_class: Option<String>,
    /// Multipart upload part size for large files (min `5MB`, default `8MB`).
    #[arg(long, value_name = "SIZE")]
    s3_part_size: Option<String>,
    /// Header-based API key (`amz-apikey`) for S3 gateways (also reads `AMZ_APIKEY`; skips SigV4).
    #[arg(long, value_name = "KEY")]
    s3_amz_apikey: Option<String>,
    /// Header-based App Key (`amz-app-key`) for S3 gateways (also reads `AMZ_APP_KEY`; pair with `--s3-amz-app-key-secret`).
    #[arg(long, value_name = "KEY")]
    s3_amz_app_key: Option<String>,
    /// Header-based App Key Secret (`amz-app-key-secret`) for S3 gateways (also reads `AMZ_APP_KEY_SECRET`).
    #[arg(long, value_name = "SECRET")]
    s3_amz_app_key_secret: Option<String>,
}

impl S3Args {
    fn to_overrides(&self) -> S3CliOverrides {
        S3CliOverrides {
            region: self.s3_region.clone(),
            endpoint: self.s3_endpoint.clone(),
            profile: self.s3_profile.clone(),
            path_style: self.s3_path_style,
            storage_class: self.s3_storage_class.clone(),
            part_size: self.s3_part_size.clone(),
            amz_apikey: self.s3_amz_apikey.clone(),
            amz_app_key: self.s3_amz_app_key.clone(),
            amz_app_key_secret: self.s3_amz_app_key_secret.clone(),
        }
    }
}

#[derive(Subcommand, Debug)]
enum Commands {
    /// Copy a source file/directory to a local path, `ehcopy://host:port/subpath` server, or `s3://bucket/prefix`.
    #[command(after_help = "\
EXAMPLES:
  # Local copy with sync (skip unchanged) and BLAKE3 verification
  ehcopy copy /data/src /mnt/backup/dst --sync --verify --preserve-meta

  # Local copy with speed, RAM, and CPU caps
  ehcopy copy /data/src /mnt/backup/dst --max-speed 100MB/s --max-ram 256MB --max-cpu 50%

  # Remote copy to an ehcopy server
  ehcopy copy /data/src ehcopy://10.0.0.5:9000/backup/app --token EHC-1234-5678-9ABC

  # Upload to AWS S3 or S3-compatible store (MinIO, R2, Ceph)
  ehcopy copy /data/src s3://my-bucket/backup/app --sync --verify --preserve-meta
  ehcopy copy /data/src s3://my-bucket/backup/app --s3-endpoint http://127.0.0.1:9000

  # Headless automation with NDJSON telemetry
  ehcopy copy /data/src /mnt/backup/dst --json --state /var/tmp/ehcopy-state")]
    Copy {
        /// Source file or directory path.
        #[arg(value_name = "SRC")]
        src: String,
        /// Destination local path, UNC path, `ehcopy://<HOST>:<PORT>/<SUBPATH>`, or `s3://<BUCKET>[/<PREFIX>]`.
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
        #[command(flatten)]
        s3: S3Args,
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
        #[command(flatten)]
        s3: S3Args,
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
    /// Inspect completed files recorded in `<state_dir>/checkpoint.redb`.
    #[command(after_help = "\
EXAMPLES:
  # Show checkpoint summary and first 50 completed files
  ehcopy checkpoint --state ./state

  # Show all entries matching a filter
  ehcopy checkpoint --state ./state --filter .rlib --limit 0

  # Dump all checkpoint entries as NDJSON
  ehcopy checkpoint --state ./state --json")]
    Checkpoint {
        /// State directory containing `checkpoint.redb`.
        #[arg(long, value_name = "DIR", default_value = "./.ehcopy-state")]
        state: PathBuf,
        /// Maximum number of entries to print (0 = all; default: 50 in text mode, all in --json).
        #[arg(long, value_name = "N")]
        limit: Option<usize>,
        /// Filter entries whose source or destination path contains this substring.
        #[arg(long, value_name = "TEXT")]
        filter: Option<String>,
        /// Print only the summary count and total bytes without listing individual files.
        #[arg(long)]
        summary: bool,
        /// Emit entries as newline-delimited JSON (NDJSON).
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
                    if stop_flag.swap(true, Ordering::SeqCst) {
                        std::process::exit(130);
                    }
                    eprintln!("Stopping cleanly... (press Ctrl+C again to force exit)");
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

fn format_bytes(bytes: u64) -> String {
    const KB: f64 = 1024.0;
    const MB: f64 = 1024.0 * 1024.0;
    const GB: f64 = 1024.0 * 1024.0 * 1024.0;
    const TB: f64 = 1024.0 * 1024.0 * 1024.0 * 1024.0;
    let b = bytes as f64;
    if b >= TB {
        format!("{:.2} TB", b / TB)
    } else if b >= GB {
        format!("{:.2} GB", b / GB)
    } else if b >= MB {
        format!("{:.1} MB", b / MB)
    } else if b >= KB {
        format!("{:.1} KB", b / KB)
    } else {
        format!("{} B", bytes)
    }
}

fn spawn_progress_printer(
    mut telemetry_rx: watch::Receiver<TelemetrySnapshot>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut last_print = Instant::now() - Duration::from_secs(2);
        loop {
            if telemetry_rx.changed().await.is_err() {
                break;
            }
            let snap = telemetry_rx.borrow().clone();
            if snap.finished {
                break;
            }
            if last_print.elapsed() < Duration::from_secs(1) {
                continue;
            }
            last_print = Instant::now();
            let pct = if snap.total_bytes > 0 {
                (snap.completed_bytes as f64 / snap.total_bytes as f64 * 100.0).min(100.0)
            } else if snap.total_files > 0 {
                (snap.completed_files as f64 / snap.total_files as f64 * 100.0).min(100.0)
            } else {
                0.0
            };
            let scan_tag = if snap.scanning { " (scanning)" } else { "" };
            let wire_part = if snap.wire_bytes_processed > 0
                && snap.wire_bytes_processed != snap.raw_bytes_processed
            {
                format!(" | wire {}", format_bytes(snap.wire_bytes_processed))
            } else {
                String::new()
            };
            let eta_part = match snap.eta_secs {
                Some(s) if s > 0 => format!(" | ETA {}s", s),
                _ => String::new(),
            };
            println!(
                "[{:5.1}%] {}/{} files | {} / {} | {}/s{}{}{}",
                pct,
                snap.completed_files,
                snap.total_files,
                format_bytes(snap.completed_bytes),
                format_bytes(snap.total_bytes),
                format_bytes(snap.current_speed_bps),
                wire_part,
                eta_part,
                scan_tag,
            );
            let _ = std::io::stdout().flush();
        }
    })
}

fn spawn_tui_with_log_fallback(
    tel_rx: watch::Receiver<TelemetrySnapshot>,
    cmd_tx: mpsc::Sender<ControlMessage>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let _ = run_tui_loop(tel_rx.clone(), cmd_tx, true).await;
        if !tel_rx.borrow().finished {
            println!(
                "Switched to log mode (transfer still running — press Ctrl+C to stop cleanly)."
            );
            let _ = std::io::stdout().flush();
            let _ = spawn_progress_printer(tel_rx).await;
        }
    })
}

fn spawn_remote_control_loop(
    gov: Arc<ResourceGovernor>,
    client: Arc<EhcopyClient>,
    stop_flag: Arc<AtomicBool>,
    mut cmd_rx: mpsc::Receiver<ControlMessage>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {
                    if stop_flag.swap(true, Ordering::SeqCst) {
                        std::process::exit(130);
                    }
                    eprintln!("Stopping cleanly... (press Ctrl+C again to force exit)");
                }
                msg = cmd_rx.recv() => {
                    match msg {
                        Some(ControlMessage::SetLimits(lim)) => {
                            let _ = client.set_limits(lim).await;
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
    let cli = Cli::parse();

    let default_log = match &cli.command {
        Commands::Serve { json: false, .. } => "info",
        _ => "error",
    };
    let env_filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new(default_log));
    tracing_subscriber::fmt()
        .with_env_filter(env_filter)
        .with_writer(std::io::stderr)
        .init();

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
            s3,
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
                let client =
                    Arc::new(EhcopyClient::connect(&remote, &tok, Arc::clone(&gov)).await?);

                let (tel_tx, tel_rx) = watch::channel(TelemetrySnapshot {
                    mode: OperatingMode::ClientServer,
                    role: NodeRole::Client,
                    source_clock: ClockInfo::now_local(),
                    target_clock: client.server_clock,
                    copy_options: opts.clone(),
                    max_parallel_lanes: gov.target_parallel_lanes(4) as u32,
                    active_limits: gov.active_limits(),
                    ..TelemetrySnapshot::default()
                });
                let (cmd_tx, cmd_rx) = mpsc::channel(32);
                let _ipc = IpcServer::start(&state, tel_rx.clone(), cmd_tx.clone()).ok();
                let _ctrl = spawn_remote_control_loop(
                    Arc::clone(&gov),
                    Arc::clone(&client),
                    Arc::clone(&stop_flag),
                    cmd_rx,
                );

                let use_tui = !json && !no_tui && std::io::stdout().is_terminal();
                let copy_start = Instant::now();
                if !json && !use_tui {
                    println!("Connected to {}", dst);
                    let _ = std::io::stdout().flush();
                }
                let json_task = if json {
                    Some(spawn_json_printer(tel_rx.clone()))
                } else {
                    None
                };
                let tui_task = if use_tui {
                    Some(spawn_tui_with_log_fallback(tel_rx.clone(), cmd_tx.clone()))
                } else {
                    None
                };
                let progress_task = if !json && !use_tui {
                    Some(spawn_progress_printer(tel_rx.clone()))
                } else {
                    None
                };

                let stats = client
                    .copy_path_with_telemetry(
                        Path::new(&src),
                        &state,
                        &opts,
                        Arc::clone(&stop_flag),
                        Some(tel_tx),
                    )
                    .await?;

                if let Some(t) = tui_task {
                    let _ = t.await;
                }
                if let Some(j) = json_task {
                    let _ = j.await;
                }
                if let Some(p) = progress_task {
                    let _ = p.await;
                }
                client.close();

                if !json {
                    let elapsed = copy_start.elapsed().as_secs_f64().max(0.001);
                    let avg_bps = (stats.raw_bytes as f64 / elapsed) as u64;
                    if stats.stopped {
                        println!(
                            "Stopped cleanly: {} files transferred ({} resumed) in {:.1}s. Re-run with --resume --state {} to continue.",
                            stats.files_transferred,
                            stats.files_skipped_resumed,
                            elapsed,
                            state.display()
                        );
                    } else {
                        println!(
                            "Completed: {} files ({} resumed, {} raw, {} wire) in {:.1}s ({}/s)",
                            stats.files_transferred,
                            stats.files_skipped_resumed,
                            format_bytes(stats.raw_bytes),
                            format_bytes(stats.wire_bytes),
                            elapsed,
                            format_bytes(avg_bps),
                        );
                    }
                    let _ = std::io::stdout().flush();
                }
                return Ok(());
            }

            if S3Target::is_s3(&dst) {
                let s3_cfg = S3ClientConfig::resolve(&s3.to_overrides(), &cfg.s3)?;
                let s3_client = S3Client::new(s3_cfg)?;

                let (tel_tx, tel_rx) = watch::channel(TelemetrySnapshot {
                    mode: OperatingMode::S3,
                    role: NodeRole::S3,
                    copy_options: opts.clone(),
                    max_parallel_lanes: gov.target_parallel_lanes(4) as u32,
                    active_limits: gov.active_limits(),
                    ..TelemetrySnapshot::default()
                });
                let (cmd_tx, cmd_rx) = mpsc::channel(32);
                let _ipc = IpcServer::start(&state, tel_rx.clone(), cmd_tx.clone()).ok();
                let _ctrl = spawn_control_loop(Arc::clone(&gov), Arc::clone(&stop_flag), cmd_rx);

                let use_tui = !json && !no_tui && std::io::stdout().is_terminal();
                let copy_start = Instant::now();
                let json_task = if json {
                    Some(spawn_json_printer(tel_rx.clone()))
                } else {
                    None
                };
                let tui_task = if use_tui {
                    Some(spawn_tui_with_log_fallback(tel_rx.clone(), cmd_tx.clone()))
                } else {
                    None
                };
                let progress_task = if !json && !use_tui {
                    Some(spawn_progress_printer(tel_rx.clone()))
                } else {
                    None
                };

                let engine = S3UploadEngine::new(
                    s3_client,
                    Arc::clone(&gov),
                    opts,
                    state.clone(),
                    Some(tel_tx),
                )
                .with_stop_flag(stop_flag);
                let report = engine.copy_single(Path::new(&src), &dst).await?;

                if let Some(t) = tui_task {
                    let _ = t.await;
                }
                if let Some(j) = json_task {
                    let _ = j.await;
                }
                if let Some(p) = progress_task {
                    let _ = p.await;
                }

                if !json {
                    let elapsed = copy_start.elapsed().as_secs_f64().max(0.001);
                    let avg_bps = (report.bytes_uploaded as f64 / elapsed) as u64;
                    if report.stopped {
                        println!(
                            "Stopped cleanly: {} files uploaded ({} resumed), {} in {:.1}s. Re-run with --resume --state {} to continue.",
                            report.files_uploaded,
                            report.files_skipped_resumed,
                            format_bytes(report.bytes_uploaded),
                            elapsed,
                            state.display()
                        );
                    } else {
                        println!(
                            "Done: {} files uploaded ({} skipped unchanged, {} resumed), {} in {:.1}s ({}/s), {} issues",
                            report.files_uploaded,
                            report.files_skipped_unchanged,
                            report.files_skipped_resumed,
                            format_bytes(report.bytes_uploaded),
                            elapsed,
                            format_bytes(avg_bps),
                            report.issues.len()
                        );
                    }
                    if let Some(mp) = report.manifest_path {
                        println!("Issue manifest written to: {}", mp.display());
                    }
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
                Some(spawn_tui_with_log_fallback(tel_rx.clone(), cmd_tx.clone()))
            } else {
                None
            };
            let progress_task = if !json && !use_tui {
                Some(spawn_progress_printer(tel_rx.clone()))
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
            if let Some(p) = progress_task {
                let _ = p.await;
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
                role: NodeRole::Server,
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

            // Periodic telemetry heartbeat + server progress logs
            let gov_hb = Arc::clone(&gov);
            let srv_stats = Arc::clone(&server.stats);
            let hb_task = tokio::spawn(async move {
                let mut interval = tokio::time::interval(Duration::from_millis(250));
                let mut prev_bytes = 0u64;
                let mut prev_files = 0u64;
                let mut prev_ts = Instant::now();
                let mut last_log = Instant::now();
                let mut history = Vec::with_capacity(240);
                let start_time = Instant::now();
                loop {
                    interval.tick().await;
                    let now = ClockInfo::now_local();
                    let raw_bytes = srv_stats.raw_bytes_received.load(Ordering::Relaxed);
                    let wire_bytes = srv_stats.wire_bytes_received.load(Ordering::Relaxed);
                    let files = srv_stats.files_received.load(Ordering::Relaxed);
                    let skipped = srv_stats.files_skipped_unchanged.load(Ordering::Relaxed);
                    let conns = srv_stats.active_connections.load(Ordering::Relaxed);
                    let raw_frames = srv_stats.raw_frames.load(Ordering::Relaxed);
                    let compressed_frames = srv_stats.compressed_frames.load(Ordering::Relaxed);
                    let client_snap = srv_stats.client_telemetry.lock().unwrap().clone();

                    let dt = prev_ts.elapsed().as_secs_f64().max(0.001);
                    let delta = raw_bytes.saturating_sub(prev_bytes);
                    let speed_bps = (delta as f64 / dt) as u64;
                    prev_bytes = raw_bytes;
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
                    let files_per_sec = files as f64 / elapsed;

                    if !json
                        && last_log.elapsed() >= Duration::from_secs(2)
                        && (delta > 0 || files != prev_files)
                    {
                        last_log = Instant::now();
                        prev_files = files;
                        println!(
                            "[serve] {} active conn(s) | {} files | {} raw ({} wire) | {}/s",
                            conns,
                            files,
                            format_bytes(raw_bytes),
                            format_bytes(wire_bytes),
                            format_bytes(speed_bps),
                        );
                        let _ = std::io::stdout().flush();
                    }

                    let (
                        source_clock,
                        total_bytes,
                        completed_bytes,
                        total_files,
                        completed_files,
                        total_folders,
                        completed_folders,
                        scanning,
                        eta_secs,
                        active_transfers,
                        small_lane_workers,
                        large_lane_workers,
                        sess_raw_bytes,
                        sess_wire_bytes,
                        sess_raw_frames,
                        sess_comp_frames,
                        sess_fps,
                        sess_opts,
                        sess_max_lanes,
                    ) = if let Some(cs) = client_snap {
                        (
                            cs.source_clock,
                            cs.total_bytes,
                            cs.completed_bytes,
                            cs.total_files,
                            cs.completed_files,
                            cs.total_folders,
                            cs.completed_folders,
                            cs.scanning,
                            cs.eta_secs,
                            cs.active_transfers,
                            cs.small_lane_workers,
                            cs.large_lane_workers,
                            cs.raw_bytes_processed,
                            cs.wire_bytes_processed,
                            cs.raw_frames,
                            cs.compressed_frames,
                            cs.files_per_sec,
                            cs.copy_options,
                            cs.max_parallel_lanes,
                        )
                    } else {
                        (
                            now,
                            0,
                            raw_bytes,
                            0,
                            files + skipped,
                            0,
                            0,
                            conns > 0,
                            None,
                            Vec::new(),
                            if conns > 0 { 1 } else { 0 },
                            if conns > 0 { 1 } else { 0 },
                            raw_bytes,
                            wire_bytes,
                            raw_frames,
                            compressed_frames,
                            files_per_sec,
                            CopyOptions::default(),
                            gov_hb.target_parallel_lanes(4) as u32,
                        )
                    };

                    let _ = tel_tx.send(TelemetrySnapshot {
                        mode: OperatingMode::ClientServer,
                        role: NodeRole::Server,
                        source_clock,
                        target_clock: now,
                        total_bytes,
                        completed_bytes,
                        total_files,
                        completed_files,
                        total_folders,
                        completed_folders,
                        skipped_unchanged_files: skipped,
                        current_speed_bps: speed_bps,
                        speed_history_mbps: history.clone(),
                        files_per_sec: sess_fps,
                        raw_bytes_processed: sess_raw_bytes,
                        wire_bytes_processed: sess_wire_bytes,
                        raw_frames: sess_raw_frames,
                        compressed_frames: sess_comp_frames,
                        active_connections: conns,
                        active_transfers,
                        copy_options: sess_opts,
                        max_parallel_lanes: sess_max_lanes,
                        active_limits: gov_hb.active_limits(),
                        ram_used_bytes: gov_hb.slab_pool.in_use_bytes(),
                        cpu_percent: gov_hb.cpu.max_cpu_percent(),
                        small_lane_workers,
                        large_lane_workers,
                        scanning,
                        paused: gov_hb.is_paused(),
                        eta_secs,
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
            s3,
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

            let mut local_pairs = Vec::new();
            let mut remote_pairs = Vec::new();
            let mut s3_pairs = Vec::new();
            for p in all_pairs {
                if RemoteTarget::is_remote(&p.dst) {
                    remote_pairs.push(p);
                } else if S3Target::is_s3(&p.dst) {
                    s3_pairs.push(p);
                } else {
                    local_pairs.push(p);
                }
            }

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
                    Some(spawn_tui_with_log_fallback(tel_rx.clone(), cmd_tx.clone()))
                } else {
                    None
                };
                let progress_task = if !json && !use_tui {
                    Some(spawn_progress_printer(tel_rx.clone()))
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
                if let Some(p) = progress_task {
                    let _ = p.await;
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
                    let client =
                        Arc::new(EhcopyClient::connect(&target, &tok, Arc::clone(&gov)).await?);
                    let (tel_tx, tel_rx) = watch::channel(TelemetrySnapshot {
                        mode: OperatingMode::ClientServer,
                        source_clock: ClockInfo::now_local(),
                        target_clock: client.server_clock,
                        active_limits: gov.active_limits(),
                        ..TelemetrySnapshot::default()
                    });
                    let (cmd_tx, cmd_rx) = mpsc::channel(32);
                    let _ipc = IpcServer::start(&state, tel_rx.clone(), cmd_tx.clone()).ok();
                    let _ctrl = spawn_remote_control_loop(
                        Arc::clone(&gov),
                        Arc::clone(&client),
                        Arc::clone(&stop_flag),
                        cmd_rx,
                    );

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
                    let progress_task = if !json && !use_tui {
                        Some(spawn_progress_printer(tel_rx.clone()))
                    } else {
                        None
                    };

                    let stats = client
                        .copy_path_with_telemetry(
                            Path::new(&pair.src),
                            &state,
                            &opts,
                            Arc::clone(&stop_flag),
                            Some(tel_tx),
                        )
                        .await?;

                    if let Some(t) = tui_task {
                        let _ = t.await;
                    }
                    if let Some(j) = json_task {
                        let _ = j.await;
                    }
                    if let Some(p) = progress_task {
                        let _ = p.await;
                    }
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

            // Execute S3 `s3://` pairs via S3UploadEngine
            if !s3_pairs.is_empty() {
                let s3_cfg = S3ClientConfig::resolve(&s3.to_overrides(), &cfg.s3)?;
                let s3_client = S3Client::new(s3_cfg)?;

                let (tel_tx, tel_rx) = watch::channel(TelemetrySnapshot {
                    mode,
                    role: NodeRole::S3,
                    copy_options: opts.clone(),
                    max_parallel_lanes: gov.target_parallel_lanes(4) as u32,
                    active_limits: gov.active_limits(),
                    ..TelemetrySnapshot::default()
                });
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
                    Some(spawn_tui_with_log_fallback(tel_rx.clone(), cmd_tx.clone()))
                } else {
                    None
                };
                let progress_task = if !json && !use_tui {
                    Some(spawn_progress_printer(tel_rx.clone()))
                } else {
                    None
                };

                let engine = S3UploadEngine::new(
                    s3_client,
                    Arc::clone(&gov),
                    opts.clone(),
                    state.clone(),
                    Some(tel_tx),
                )
                .with_stop_flag(Arc::clone(&stop_flag));
                let report = engine.run_pairs(mode, &s3_pairs, Vec::new()).await?;

                if let Some(t) = tui_task {
                    let _ = t.await;
                }
                if let Some(j) = json_task {
                    let _ = j.await;
                }
                if let Some(p) = progress_task {
                    let _ = p.await;
                }

                if !json {
                    println!(
                        "S3 batch done: {} files uploaded ({} skipped unchanged, {} resumed), {} bytes, {} issues",
                        report.files_uploaded,
                        report.files_skipped_unchanged,
                        report.files_skipped_resumed,
                        report.bytes_uploaded,
                        report.issues.len()
                    );
                    if let Some(mp) = report.manifest_path {
                        println!("Issue manifest written to: {}", mp.display());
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

        Commands::Checkpoint {
            state,
            limit,
            filter,
            summary,
            json,
        } => {
            let mut entries = CheckpointJournal::read_entries(&state)?;
            let total_entries = entries.len();
            let total_bytes: u64 = entries.iter().map(|e| e.size).sum();

            if let Some(ref f) = filter {
                entries.retain(|e| e.src.contains(f) || e.dst.contains(f));
            }
            let matched = entries.len();
            let matched_bytes: u64 = entries.iter().map(|e| e.size).sum();

            let max_show = match limit {
                Some(0) => entries.len(),
                Some(n) => n.min(entries.len()),
                None if json => entries.len(),
                None => 50.min(entries.len()),
            };

            if json {
                if summary {
                    println!(
                        "{}",
                        serde_json::json!({
                            "checkpoint": state.join("checkpoint.redb").display().to_string(),
                            "total_files": total_entries,
                            "total_bytes": total_bytes,
                            "matched_files": matched,
                            "matched_bytes": matched_bytes,
                        })
                    );
                } else {
                    for e in entries.iter().take(max_show) {
                        println!("{}", serde_json::to_string(e)?);
                    }
                }
                return Ok(());
            }

            println!(
                "Checkpoint: {}",
                state.join("checkpoint.redb").display()
            );
            if filter.is_some() {
                println!(
                    "Completed files: {} ({} total) | Matched: {} ({})",
                    total_entries,
                    format_bytes(total_bytes),
                    matched,
                    format_bytes(matched_bytes),
                );
            } else {
                println!(
                    "Completed files: {} ({} total)",
                    total_entries,
                    format_bytes(total_bytes),
                );
            }

            if !summary && !entries.is_empty() {
                if max_show < matched {
                    println!(
                        "Showing {} of {} entries (use --limit 0 to show all):",
                        max_show, matched
                    );
                }
                for e in entries.iter().take(max_show) {
                    let ts = ClockInfo {
                        unix_secs: e.mtime_secs,
                        utc_offset_secs: 0,
                    }
                    .to_fixed_offset()
                    .map(|dt| dt.format("%Y-%m-%d %H:%M:%S UTC").to_string())
                    .unwrap_or_else(|| e.mtime_secs.to_string());
                    println!("  {:>10}  {}  {} -> {}", format_bytes(e.size), ts, e.src, e.dst);
                }
            }
        }
    }

    Ok(())
}
