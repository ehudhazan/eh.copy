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
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, watch};

#[derive(Parser, Debug)]
#[command(
    name = "ehcopy",
    version,
    about = "eh.Copy — blazing-fast, portable file copy tool with Standalone & Client-Server modes"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand, Debug)]
enum Commands {
    /// Copy a source file/directory to a local path or `ehcopy://host:port/subpath` server.
    Copy {
        src: String,
        dst: String,
        #[arg(long)]
        sync: bool,
        #[arg(long)]
        verify: bool,
        #[arg(long)]
        preserve_meta: bool,
        #[arg(long)]
        dereference_links: bool,
        #[arg(long)]
        token: Option<String>,
        #[arg(long)]
        max_speed: Option<String>,
        #[arg(long)]
        max_ram: Option<String>,
        #[arg(long)]
        max_cpu: Option<String>,
        #[arg(long, default_value = "./.ehcopy-state")]
        state: PathBuf,
        #[arg(long)]
        config: Option<PathBuf>,
        #[arg(long)]
        json: bool,
        #[arg(long)]
        no_tui: bool,
    },
    /// Run a zero-install QUIC + TLS 1.3 receiver server.
    Serve {
        #[arg(long, default_value = "0.0.0.0:9000")]
        listen: SocketAddr,
        #[arg(long)]
        root: PathBuf,
        #[arg(long)]
        token: Option<String>,
        #[arg(long)]
        max_speed: Option<String>,
        #[arg(long)]
        max_ram: Option<String>,
        #[arg(long)]
        max_cpu: Option<String>,
        #[arg(long, default_value = "./.ehcopy-state")]
        state: PathBuf,
        #[arg(long)]
        config: Option<PathBuf>,
        #[arg(long)]
        json: bool,
    },
    /// Execute a multi-pair `--batch` SRC TRG list file or re-ingest an issue `--manifest`.
    Run {
        #[arg(long, conflicts_with = "manifest")]
        batch: Option<PathBuf>,
        #[arg(long, conflicts_with = "batch")]
        manifest: Option<PathBuf>,
        #[arg(long)]
        token: Option<String>,
        #[arg(long)]
        sync: bool,
        #[arg(long)]
        verify: bool,
        #[arg(long)]
        preserve_meta: bool,
        #[arg(long)]
        dereference_links: bool,
        #[arg(long)]
        max_speed: Option<String>,
        #[arg(long)]
        max_ram: Option<String>,
        #[arg(long)]
        max_cpu: Option<String>,
        #[arg(long, default_value = "./.ehcopy-state")]
        state: PathBuf,
        #[arg(long)]
        config: Option<PathBuf>,
        #[arg(long)]
        json: bool,
        #[arg(long)]
        no_tui: bool,
    },
    /// Attach live TUI (or `--json` stream) to a running local/container ehcopy session.
    Attach {
        #[arg(long, default_value = "./.ehcopy-state")]
        state: PathBuf,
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
    mut cmd_rx: mpsc::Receiver<ControlMessage>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        while let Some(msg) = cmd_rx.recv().await {
            match msg {
                ControlMessage::SetLimits(lim) => {
                    gov.apply_limits(lim);
                }
                ControlMessage::Pause => gov.set_paused(true),
                ControlMessage::Resume => gov.set_paused(false),
                ControlMessage::Shutdown => break,
                _ => {}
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
                ..CopyOptions::default()
            };

            if RemoteTarget::is_remote(&dst) {
                let remote = RemoteTarget::parse(&dst)?;
                let tok =
                    token.context("--token is required when copying to ehcopy:// remote target")?;
                let client = EhcopyClient::connect(&remote, &tok, Arc::clone(&gov)).await?;
                let stats = client.copy_path(Path::new(&src), &state, &opts).await?;
                client.close();
                if json {
                    println!(
                        "{}",
                        serde_json::json!({
                            "mode": "CLIENT-SERVER",
                            "files_transferred": stats.files_transferred,
                            "files_skipped_unchanged": stats.files_skipped_unchanged,
                            "raw_bytes": stats.raw_bytes,
                            "wire_bytes": stats.wire_bytes,
                            "finished": true,
                        })
                    );
                } else {
                    println!(
                        "Completed: {} files ({} raw bytes, {} wire bytes)",
                        stats.files_transferred, stats.raw_bytes, stats.wire_bytes
                    );
                }
                return Ok(());
            }

            let (tel_tx, tel_rx) = watch::channel(TelemetrySnapshot::default());
            let (cmd_tx, cmd_rx) = mpsc::channel(32);
            let _ipc = IpcServer::start(&state, tel_rx.clone(), cmd_tx.clone()).ok();
            let _ctrl = spawn_control_loop(Arc::clone(&gov), cmd_rx);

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

            let engine = StandaloneEngine::new(Arc::clone(&gov), opts, state, Some(tel_tx));
            let report = engine.copy_single(Path::new(&src), Path::new(&dst)).await?;

            if let Some(t) = tui_task {
                let _ = t.await;
            }
            if let Some(j) = json_task {
                let _ = j.await;
            }

            if !json {
                println!(
                    "Done: {} files copied ({} skipped unchanged), {} bytes, {} issues",
                    report.files_copied,
                    report.files_skipped_unchanged,
                    report.bytes_copied,
                    report.issues.len()
                );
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
                ..CopyOptions::default()
            };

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
                let _ctrl = spawn_control_loop(Arc::clone(&gov), cmd_rx);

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
                );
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
