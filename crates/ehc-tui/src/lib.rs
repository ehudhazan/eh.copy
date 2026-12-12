//! Immediate-mode `ratatui` + `crossterm` pure ANSI/VT100 TUI dashboard for eh.Copy.

use crossterm::cursor::{MoveTo, Show};
use crossterm::event::{self, Event, KeyCode, KeyEvent, KeyEventKind, KeyModifiers};
use crossterm::execute;
use crossterm::terminal::{
    disable_raw_mode, enable_raw_mode, Clear as TermClear, ClearType, EnterAlternateScreen,
    LeaveAlternateScreen,
};
use ehc_core::types::{
    parse_byte_size, parse_cpu_percent, parse_speed_bps, ControlMessage, NodeRole, ResourceLimits,
    TelemetrySnapshot,
};
use ratatui::backend::CrosstermBackend;
use ratatui::layout::{Constraint, Direction, Layout, Rect};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{
    Block, Borders, Clear, Gauge, List, ListItem, Paragraph, RenderDirection, Sparkline,
};
use ratatui::{Frame, Terminal};
use std::io::{self, Write};
use std::time::Duration;
use thiserror::Error;
use tokio::sync::{mpsc, watch};

#[derive(Debug, Error)]
pub enum TuiError {
    #[error("I/O error: {0}")]
    Io(#[from] io::Error),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LimitField {
    Speed,
    Ram,
    Cpu,
    Apply,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SpeedUnit {
    Unlimited,
    Kbps,
    Mbps,
    Gbps,
}

impl SpeedUnit {
    pub fn as_str(&self) -> &'static str {
        match self {
            SpeedUnit::Unlimited => "unlimited",
            SpeedUnit::Kbps => "KB/s",
            SpeedUnit::Mbps => "MB/s",
            SpeedUnit::Gbps => "GB/s",
        }
    }

    pub fn next(self) -> Self {
        match self {
            SpeedUnit::Unlimited => SpeedUnit::Kbps,
            SpeedUnit::Kbps => SpeedUnit::Mbps,
            SpeedUnit::Mbps => SpeedUnit::Gbps,
            SpeedUnit::Gbps => SpeedUnit::Unlimited,
        }
    }

    pub fn prev(self) -> Self {
        match self {
            SpeedUnit::Unlimited => SpeedUnit::Gbps,
            SpeedUnit::Kbps => SpeedUnit::Unlimited,
            SpeedUnit::Mbps => SpeedUnit::Kbps,
            SpeedUnit::Gbps => SpeedUnit::Mbps,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SizeUnit {
    Mb,
    Gb,
}

impl SizeUnit {
    pub fn as_str(&self) -> &'static str {
        match self {
            SizeUnit::Mb => "MB",
            SizeUnit::Gb => "GB",
        }
    }

    pub fn toggle(self) -> Self {
        match self {
            SizeUnit::Mb => SizeUnit::Gb,
            SizeUnit::Gb => SizeUnit::Mb,
        }
    }
}

#[derive(Debug, Clone)]
pub struct TuiState {
    pub snapshot: TelemetrySnapshot,
    pub show_issues: bool,
    pub show_limits_modal: bool,
    pub active_field: LimitField,
    pub editing_value: bool,
    pub speed_value: String,
    pub speed_unit: SpeedUnit,
    pub ram_value: String,
    pub ram_unit: SizeUnit,
    pub cpu_value: String,
    pub modal_error: Option<String>,
    pub status_notice: Option<String>,
    pub exit_on_finish: bool,
    pub ctrl_c_count: u8,
}

impl Default for TuiState {
    fn default() -> Self {
        Self::from_snapshot(TelemetrySnapshot::default())
    }
}

impl TuiState {
    pub fn from_snapshot(snapshot: TelemetrySnapshot) -> Self {
        let mut s = Self {
            snapshot,
            show_issues: false,
            show_limits_modal: false,
            active_field: LimitField::Speed,
            editing_value: false,
            speed_value: "100".to_string(),
            speed_unit: SpeedUnit::Unlimited,
            ram_value: "256".to_string(),
            ram_unit: SizeUnit::Mb,
            cpu_value: "80".to_string(),
            modal_error: None,
            status_notice: None,
            exit_on_finish: false,
            ctrl_c_count: 0,
        };
        s.load_limits_from_snapshot();
        s
    }

    fn load_limits_from_snapshot(&mut self) {
        let lim = self.snapshot.active_limits;
        match lim.max_speed_bps {
            None => {
                self.speed_unit = SpeedUnit::Unlimited;
                self.speed_value = "100".to_string();
            }
            Some(bps) if bps >= 1024 * 1024 * 1024 && bps % (1024 * 1024 * 1024) == 0 => {
                self.speed_unit = SpeedUnit::Gbps;
                self.speed_value = format!("{}", bps / (1024 * 1024 * 1024));
            }
            Some(bps) if bps >= 1024 * 1024 => {
                self.speed_unit = SpeedUnit::Mbps;
                self.speed_value = format!("{}", (bps / (1024 * 1024)).max(1));
            }
            Some(bps) => {
                self.speed_unit = SpeedUnit::Kbps;
                self.speed_value = format!("{}", (bps / 1024).max(1));
            }
        }

        if lim.max_ram_bytes >= 1024 * 1024 * 1024 && lim.max_ram_bytes % (1024 * 1024 * 1024) == 0
        {
            self.ram_unit = SizeUnit::Gb;
            self.ram_value = format!("{}", lim.max_ram_bytes / (1024 * 1024 * 1024));
        } else {
            self.ram_unit = SizeUnit::Mb;
            self.ram_value = format!("{}", (lim.max_ram_bytes / (1024 * 1024)).max(1));
        }

        self.cpu_value = format!("{}", lim.max_cpu_percent);
    }

    pub fn open_limits_modal(&mut self) {
        self.load_limits_from_snapshot();
        self.active_field = LimitField::Speed;
        self.editing_value = false;
        self.modal_error = None;
        self.show_limits_modal = true;
    }

    pub fn parse_modal_limits(&self) -> Result<ResourceLimits, String> {
        let speed_expr = match self.speed_unit {
            SpeedUnit::Unlimited => "unlimited".to_string(),
            u => format!("{}{}", self.speed_value.trim(), u.as_str()),
        };
        let ram_expr = format!("{}{}", self.ram_value.trim(), self.ram_unit.as_str());
        let max_speed_bps =
            parse_speed_bps(&speed_expr).map_err(|e| format!("Speed: {}", e))?;
        let max_ram_bytes = parse_byte_size(&ram_expr).map_err(|e| format!("RAM: {}", e))?;
        let max_cpu_percent =
            parse_cpu_percent(self.cpu_value.trim()).map_err(|e| format!("CPU: {}", e))?;
        Ok(ResourceLimits {
            max_speed_bps,
            max_ram_bytes,
            max_cpu_percent,
        })
    }
}

/// Format byte counts cleanly for TUI display (e.g. `8.45 GB`, `512.0 MB`, `42.5 KB`).
pub fn format_bytes(bytes: u64) -> String {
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

fn truncate_left(s: &str, max_chars: usize) -> String {
    let chars: Vec<char> = s.chars().collect();
    if chars.len() <= max_chars || max_chars < 4 {
        return s.to_string();
    }
    let tail: String = chars[chars.len() - (max_chars - 3)..].iter().collect();
    format!("...{}", tail)
}

/// Immediate-mode dashboard renderer (redraws cleanly at any terminal size >= 80x24).
pub fn render_dashboard(frame: &mut Frame, state: &TuiState) {
    let area = frame.area();
    let snap = &state.snapshot;

    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(3), // 0: Top bar (Role, Mode, Clocks, Profile)
            Constraint::Length(4), // 1: Sparkline throughput
            Constraint::Length(4), // 2: Progress gauge
            Constraint::Length(4), // 3: Resource governor & copy settings
            Constraint::Length(5), // 4: Transfer totals & compression summary
            Constraint::Min(4),    // 5: Active parallel transfers (or Issues pane)
            Constraint::Length(1), // 6: Hotkeys footer
        ])
        .split(area);

    // 1. Top Bar: Brand + Role badge (SERVER / CLIENT / LOCAL) | Mode | Dual Clocks | Profile
    let role_style = match snap.role {
        NodeRole::Server => Style::default()
            .fg(Color::Black)
            .bg(Color::Magenta)
            .add_modifier(Modifier::BOLD),
        NodeRole::Client => Style::default()
            .fg(Color::Black)
            .bg(Color::Green)
            .add_modifier(Modifier::BOLD),
        NodeRole::Standalone => Style::default()
            .fg(Color::Black)
            .bg(Color::Blue)
            .add_modifier(Modifier::BOLD),
        NodeRole::S3 => Style::default()
            .fg(Color::Black)
            .bg(Color::Yellow)
            .add_modifier(Modifier::BOLD),
    };
    let mut header_spans = vec![
        Span::styled(
            " eh.Copy ",
            Style::default()
                .fg(Color::Black)
                .bg(Color::Cyan)
                .add_modifier(Modifier::BOLD),
        ),
        Span::raw(" "),
        Span::styled(format!(" {} ", snap.role.as_str()), role_style),
        Span::raw(format!(" | Mode: {}", snap.mode.as_str())),
    ];
    if snap.role == NodeRole::Server {
        if snap.active_connections > 0 {
            header_spans.push(Span::styled(
                format!(" [{} CONN]", snap.active_connections),
                Style::default()
                    .fg(Color::Green)
                    .add_modifier(Modifier::BOLD),
            ));
        } else {
            header_spans.push(Span::styled(
                " [IDLE]",
                Style::default().fg(Color::DarkGray),
            ));
        }
    }
    if snap.scanning {
        header_spans.push(Span::styled(
            " [SCANNING]",
            Style::default()
                .fg(Color::Yellow)
                .add_modifier(Modifier::BOLD),
        ));
    }
    if snap.paused {
        header_spans.push(Span::styled(
            " [PAUSED]",
            Style::default().fg(Color::Red).add_modifier(Modifier::BOLD),
        ));
    }
    header_spans.push(Span::raw(format!(
        " | SRC {} | DST {} | Profile: {}",
        snap.source_clock.format_hhmm_offset(),
        snap.target_clock.format_hhmm_offset(),
        snap.active_schedule,
    )));
    let header = Paragraph::new(Line::from(header_spans)).block(
        Block::default()
            .borders(Borders::ALL)
            .title(format!("Status — {}", snap.role.as_str())),
    );
    frame.render_widget(header, chunks[0]);

    // 2. Throughput Sparkline (starts from left, trims leading idle zeros, fills full width)
    let speed_mbps = snap.current_speed_bps as f64 / (1024.0 * 1024.0);
    let inner_w = chunks[1].width.saturating_sub(2) as usize;
    let trimmed: &[u64] = match snap.speed_history_mbps.iter().position(|&v| v > 0) {
        Some(idx) => &snap.speed_history_mbps[idx..],
        None => &[],
    };
    let spark_data: Vec<u64> = if trimmed.is_empty() {
        Vec::new()
    } else if inner_w > 0 && trimmed.len() > inner_w {
        trimmed[trimmed.len() - inner_w..].to_vec()
    } else {
        trimmed.to_vec()
    };
    let peak_mbps = spark_data.iter().copied().max().unwrap_or(0);
    let spark_title = if peak_mbps > 0 {
        format!("Throughput: {:.1} MB/s  (peak: {} MB/s)", speed_mbps, peak_mbps)
    } else {
        format!("Throughput: {:.1} MB/s", speed_mbps)
    };
    let sparkline = Sparkline::default()
        .block(Block::default().borders(Borders::ALL).title(spark_title))
        .data(&spark_data)
        .direction(RenderDirection::LeftToRight)
        .style(Style::default().fg(Color::Green));
    frame.render_widget(sparkline, chunks[1]);

    // 3. Progress Gauge + ETA (handles server idle & unknown totals cleanly)
    let is_server_idle = snap.role == NodeRole::Server
        && snap.active_connections == 0
        && snap.total_bytes == 0
        && snap.completed_bytes == 0;
    let ratio = if snap.total_bytes > 0 {
        (snap.completed_bytes as f64 / snap.total_bytes as f64).clamp(0.0, 1.0)
    } else if snap.finished {
        1.0
    } else {
        0.0
    };
    let savings_pct =
        if snap.raw_bytes_processed > 0 && snap.wire_bytes_processed <= snap.raw_bytes_processed {
            100.0 * (1.0 - (snap.wire_bytes_processed as f64 / snap.raw_bytes_processed as f64))
        } else {
            0.0
        };
    let eta_str = match snap.eta_secs {
        Some(s) => format!("{}s", s),
        None => "--".to_string(),
    };
    let copied_str = format_bytes(snap.completed_bytes);
    let total_str = format_bytes(snap.total_bytes);
    let plus = if snap.scanning { "+" } else { "" };

    let gauge_label = if is_server_idle {
        "Idle — waiting for client connection...".to_string()
    } else if snap.total_bytes == 0 && snap.completed_bytes > 0 {
        format!(
            "Receiving... {} | {} files | {:.0} f/s",
            copied_str, snap.completed_files, snap.files_per_sec,
        )
    } else if snap.scanning {
        format!(
            "Streaming... {} / {}{} | {}/{}{} files | {}/{}{} dirs | {:.0} f/s",
            copied_str,
            total_str,
            plus,
            snap.completed_files,
            snap.total_files,
            plus,
            snap.completed_folders,
            snap.total_folders,
            plus,
            snap.files_per_sec,
        )
    } else {
        format!(
            "{:.1}% | {} / {} | {}/{} files | {}/{} dirs | {:.0} f/s | ETA {}",
            ratio * 100.0,
            copied_str,
            total_str,
            snap.completed_files,
            snap.total_files,
            snap.completed_folders,
            snap.total_folders,
            snap.files_per_sec,
            eta_str
        )
    };
    let gauge = Gauge::default()
        .block(Block::default().borders(Borders::ALL).title("Progress"))
        .gauge_style(Style::default().fg(Color::Cyan))
        .ratio(ratio)
        .label(gauge_label);
    frame.render_widget(gauge, chunks[2]);

    // 4. Resource Governor & Active Settings Bar
    let speed_cap = match snap.active_limits.max_speed_bps {
        Some(bps) if bps >= 1024 * 1024 * 1024 => {
            format!("{:.1} GB/s", bps as f64 / (1024.0 * 1024.0 * 1024.0))
        }
        Some(bps) if bps >= 1024 * 1024 => format!("{} MB/s", bps / (1024 * 1024)),
        Some(bps) => format!("{} KB/s", (bps / 1024).max(1)),
        None => "unlimited".to_string(),
    };
    let lanes_cap_part = if snap.max_parallel_lanes > 0 {
        format!("  |  Max Lanes: {}", snap.max_parallel_lanes)
    } else {
        String::new()
    };
    let gov_line = Line::from(format!(
        "Speed: {:.1} MB/s (cap: {})  |  RAM: {} / {} MB  |  CPU: {}%{}",
        speed_mbps,
        speed_cap,
        snap.ram_used_bytes / (1024 * 1024),
        snap.active_limits.max_ram_bytes / (1024 * 1024),
        snap.active_limits.max_cpu_percent,
        lanes_cap_part,
    ));

    let opt = &snap.copy_options;
    let flag_span = |name: &str, enabled: bool, on_txt: &str, off_txt: &str| {
        if enabled {
            Span::styled(
                format!("[{}:{}]", name, on_txt),
                Style::default()
                    .fg(Color::Green)
                    .add_modifier(Modifier::BOLD),
            )
        } else {
            Span::styled(
                format!("[{}:{}]", name, off_txt),
                Style::default().fg(Color::DarkGray),
            )
        }
    };
    let settings_line = Line::from(vec![
        Span::raw("Settings: "),
        flag_span("SYNC", opt.sync, "ON", "OFF"),
        Span::raw(" "),
        flag_span("VERIFY", opt.verify, "ON", "OFF"),
        Span::raw(" "),
        flag_span("PRESERVE-META", opt.preserve_meta, "ON", "OFF"),
        Span::raw(" "),
        flag_span("RESUME", opt.resume, "ON", "OFF"),
        Span::raw(" "),
        flag_span("LINKS", opt.dereference_links, "FOLLOW", "SKIP"),
        Span::styled(
            format!("  |  Chunk: {}", format_bytes(opt.chunk_size as u64)),
            Style::default().fg(Color::Gray),
        ),
    ]);

    let gov_widget = Paragraph::new(vec![gov_line, settings_line]).block(
        Block::default()
            .borders(Borders::ALL)
            .title("Resource Governor & Settings"),
    );
    frame.render_widget(gov_widget, chunks[3]);

    // 5. Transfer Totals & Compression Summary
    let total_display = if snap.total_bytes > 0 {
        format!("{}{}", total_str, plus)
    } else {
        "--".to_string()
    };
    let files_display = if snap.total_files > 0 {
        format!("{}/{}{}", snap.completed_files, snap.total_files, plus)
    } else {
        format!("{}", snap.completed_files)
    };
    let folders_display = if snap.total_folders > 0 {
        format!("{}/{}{}", snap.completed_folders, snap.total_folders, plus)
    } else {
        format!("{}", snap.completed_folders)
    };

    let mut summary_lines = vec![Line::from(format!(
        "Totals: {} / {} copied  |  Files: {}  |  Folders: {}  |  Pair {}/{}",
        copied_str, total_display, files_display, folders_display, snap.pair_current, snap.pair_total,
    ))];

    if snap.mode == ehc_core::types::OperatingMode::ClientServer
        || (snap.wire_bytes_processed > 0
            && snap.wire_bytes_processed != snap.raw_bytes_processed)
    {
        let ratio_x = if snap.wire_bytes_processed > 0 {
            snap.raw_bytes_processed as f64 / snap.wire_bytes_processed as f64
        } else {
            1.0
        };
        let frames_part = if snap.compressed_frames + snap.raw_frames > 0 {
            format!(
                "  |  Frames: {} compressed, {} raw",
                snap.compressed_frames, snap.raw_frames
            )
        } else {
            String::new()
        };
        summary_lines.push(Line::from(Span::styled(
            format!(
                "Compression: Wire {} / Raw {}  (Ratio: {:.2}x / -{:.1}% saved){}",
                format_bytes(snap.wire_bytes_processed),
                format_bytes(snap.raw_bytes_processed),
                ratio_x,
                savings_pct,
                frames_part,
            ),
            Style::default().fg(Color::Cyan),
        )));
    }

    summary_lines.push(Line::from(format!(
        "Lanes: Small={}  Large={}  |  Skipped/Resumed: {}  |  Issues: RETRY={} MANUAL={} SKIPPED={}  {}",
        snap.small_lane_workers,
        snap.large_lane_workers,
        snap.skipped_unchanged_files,
        snap.issue_counts.retry,
        snap.issue_counts.manual,
        snap.issue_counts.skipped,
        state.status_notice.as_deref().unwrap_or("")
    )));

    let summary_widget = Paragraph::new(summary_lines).block(
        Block::default()
            .borders(Borders::ALL)
            .title("Transfer Totals & Compression"),
    );
    frame.render_widget(summary_widget, chunks[4]);

    // 6. Active Parallel Transfers Pane (or Issues Pane when toggled via [e])
    if state.show_issues {
        let items: Vec<ListItem> = if snap.recent_issues.is_empty() {
            vec![ListItem::new("No issues recorded.")]
        } else {
            snap.recent_issues
                .iter()
                .map(|i| {
                    ListItem::new(format!(
                        "[{}] {} | {} -> {}",
                        i.status, i.reason, i.src, i.dst
                    ))
                })
                .collect()
        };
        let list = List::new(items).block(Block::default().borders(Borders::ALL).title(format!(
            "Issues (RETRY: {} | MANUAL: {} | SKIPPED: {})",
            snap.issue_counts.retry, snap.issue_counts.manual, snap.issue_counts.skipped
        )));
        frame.render_widget(list, chunks[5]);
    } else {
        let max_path_w = chunks[5].width.saturating_sub(48).max(16) as usize;
        let items: Vec<ListItem> = if snap.active_transfers.is_empty() {
            vec![ListItem::new(Span::styled(
                if is_server_idle {
                    "Idle — no active client transfers."
                } else if snap.finished {
                    "Transfer complete."
                } else {
                    "Streaming micro-batches / scanning..."
                },
                Style::default().fg(Color::DarkGray),
            ))]
        } else {
            snap.active_transfers
                .iter()
                .map(|tr| {
                    let pct = if tr.total_bytes > 0 {
                        (tr.completed_bytes as f64 / tr.total_bytes as f64 * 100.0).min(100.0)
                    } else {
                        0.0
                    };
                    let lane_color = match tr.lane.as_str() {
                        "LARGE" => Color::Cyan,
                        "BATCH" => Color::Magenta,
                        _ => Color::Blue,
                    };
                    let codec_color = match tr.codec.as_str() {
                        "LZ4" | "ZSTD" => Color::Green,
                        _ => Color::Yellow,
                    };
                    let saved_str = if tr.wire_bytes > 0 && tr.completed_bytes > 0 {
                        let s = 100.0 * (1.0 - tr.wire_bytes as f64 / tr.completed_bytes as f64);
                        if s >= 1.0 {
                            format!(" (-{:.0}%)", s)
                        } else {
                            " (raw)".to_string()
                        }
                    } else {
                        String::new()
                    };
                    ListItem::new(Line::from(vec![
                        Span::styled(
                            format!("[{:5}]", tr.lane),
                            Style::default().fg(lane_color).add_modifier(Modifier::BOLD),
                        ),
                        Span::raw(" "),
                        Span::styled(
                            format!("[{:4}]", tr.codec),
                            Style::default()
                                .fg(codec_color)
                                .add_modifier(Modifier::BOLD),
                        ),
                        Span::raw(format!(
                            " {:5.1}% {:>9}/{:<9}{:<7} {}",
                            pct,
                            format_bytes(tr.completed_bytes),
                            format_bytes(tr.total_bytes),
                            saved_str,
                            truncate_left(&tr.path, max_path_w),
                        )),
                    ]))
                })
                .collect()
        };
        let list = List::new(items).block(Block::default().borders(Borders::ALL).title(format!(
            "Active Transfers ({} in flight)",
            snap.active_transfers.len()
        )));
        frame.render_widget(list, chunks[5]);
    }

    // 7. Hotkeys Footer
    let quit_label = if state.exit_on_finish {
        "[q] Log Mode"
    } else {
        "[q] Detach"
    };
    let footer = Paragraph::new(format!(
        " [p] Pause  [l] Limits  [r] Retry  [e] Issues  [s] Stop & Save  {}",
        quit_label
    ))
    .style(Style::default().fg(Color::Yellow));
    frame.render_widget(footer, chunks[6]);

    // Optional Modal: Live Limit Editor
    if state.show_limits_modal {
        render_limits_modal(frame, area, state);
    }
}

fn render_limits_modal(frame: &mut Frame, area: Rect, state: &TuiState) {
    let modal_w = area.width.min(62);
    let modal_h = area.height.min(13);
    let rect = Rect {
        x: area.x + area.width.saturating_sub(modal_w) / 2,
        y: area.y + area.height.saturating_sub(modal_h) / 2,
        width: modal_w,
        height: modal_h,
    };

    frame.render_widget(Clear, rect);

    let row_style = |f: LimitField| {
        if state.active_field == f {
            Style::default()
                .fg(Color::Cyan)
                .add_modifier(Modifier::BOLD)
        } else {
            Style::default().fg(Color::White)
        }
    };
    let val_style = |f: LimitField| {
        if state.active_field == f && state.editing_value {
            Style::default()
                .fg(Color::Black)
                .bg(Color::Yellow)
                .add_modifier(Modifier::BOLD)
        } else if state.active_field == f {
            Style::default()
                .fg(Color::Yellow)
                .add_modifier(Modifier::UNDERLINED)
        } else {
            Style::default().fg(Color::White)
        }
    };
    let unit_style = |f: LimitField| {
        if state.active_field == f && !state.editing_value {
            Style::default()
                .fg(Color::Black)
                .bg(Color::Cyan)
                .add_modifier(Modifier::BOLD)
        } else {
            Style::default().fg(Color::Gray)
        }
    };

    let cursor = |f: LimitField| {
        if state.active_field == f && state.editing_value {
            "█"
        } else {
            ""
        }
    };

    let speed_val_display = if state.speed_unit == SpeedUnit::Unlimited {
        "  --  ".to_string()
    } else {
        format!(" {}{} ", state.speed_value, cursor(LimitField::Speed))
    };

    let mark = |f: LimitField| if state.active_field == f { "▶ " } else { "  " };

    let mut lines = vec![
        Line::from(vec![
            Span::styled(format!("{}Speed Cap : ", mark(LimitField::Speed)), row_style(LimitField::Speed)),
            Span::styled(speed_val_display, val_style(LimitField::Speed)),
            Span::raw("  "),
            Span::styled(
                format!(" ◀ {} ▶ ", state.speed_unit.as_str()),
                unit_style(LimitField::Speed),
            ),
        ]),
        Line::from(vec![
            Span::styled(format!("{}RAM Pool  : ", mark(LimitField::Ram)), row_style(LimitField::Ram)),
            Span::styled(
                format!(" {}{} ", state.ram_value, cursor(LimitField::Ram)),
                val_style(LimitField::Ram),
            ),
            Span::raw("  "),
            Span::styled(
                format!(" ◀ {} ▶ ", state.ram_unit.as_str()),
                unit_style(LimitField::Ram),
            ),
        ]),
        Line::from(vec![
            Span::styled(format!("{}CPU Cap   : ", mark(LimitField::Cpu)), row_style(LimitField::Cpu)),
            Span::styled(
                format!(" {}{} ", state.cpu_value, cursor(LimitField::Cpu)),
                val_style(LimitField::Cpu),
            ),
            Span::raw("  "),
            Span::styled(" ◀ % (±5) ▶ ", unit_style(LimitField::Cpu)),
        ]),
        Line::from(""),
        Line::from(vec![
            Span::raw("              "),
            Span::styled(
                " [ Apply Live Limits ] ",
                if state.active_field == LimitField::Apply {
                    Style::default()
                        .fg(Color::Black)
                        .bg(Color::Green)
                        .add_modifier(Modifier::BOLD)
                } else {
                    Style::default().fg(Color::Green)
                },
            ),
        ]),
        Line::from(""),
    ];

    if let Some(err) = &state.modal_error {
        lines.push(Line::from(Span::styled(
            format!("  Error: {}", err),
            Style::default().fg(Color::Red).add_modifier(Modifier::BOLD),
        )));
    } else {
        lines.push(Line::from(""));
    }

    let hint = if state.editing_value {
        " [0-9] Type  [Backspace] Del  [Enter/Esc] Exit Field Edit"
    } else {
        " [↑↓] Row  [←→] Unit/Step  [Enter/0-9] Edit  [a] Apply  [Esc] Close"
    };
    lines.push(Line::from(Span::styled(
        hint,
        Style::default().fg(Color::Yellow),
    )));

    let modal = Paragraph::new(lines).block(
        Block::default()
            .borders(Borders::ALL)
            .title("Edit Live Resource Limits")
            .style(Style::default().bg(Color::Black).fg(Color::White)),
    );
    frame.render_widget(modal, rect);
}

/// Run the interactive TUI loop at 4 Hz until user presses `q` or the session finishes.
pub async fn run_tui_loop(
    mut telemetry_rx: watch::Receiver<TelemetrySnapshot>,
    cmd_tx: mpsc::Sender<ControlMessage>,
    exit_on_finish: bool,
) -> Result<(), TuiError> {
    enable_raw_mode()?;
    let mut stdout = io::stdout();
    execute!(stdout, EnterAlternateScreen)?;
    let backend = CrosstermBackend::new(stdout);
    let mut terminal = Terminal::new(backend)?;

    let mut state = TuiState::from_snapshot(telemetry_rx.borrow().clone());
    state.exit_on_finish = exit_on_finish;
    let mut tick = tokio::time::interval(Duration::from_millis(250));

    let mut force_exit = false;
    let res = loop {
        state.snapshot = telemetry_rx.borrow().clone();
        if let Err(e) = terminal.draw(|f| render_dashboard(f, &state)) {
            break Err(TuiError::Io(e));
        }

        if exit_on_finish && state.snapshot.finished {
            break Ok(());
        }

        // Poll crossterm events without blocking Tokio runtime
        if event::poll(Duration::from_millis(20))? {
            if let Event::Key(key) = event::read()? {
                if key.kind == KeyEventKind::Press
                    && handle_key_event(key, &mut state, &cmd_tx).await
                {
                    if state.ctrl_c_count >= 2 {
                        force_exit = true;
                    }
                    break Ok(());
                }
            }
        }

        tokio::select! {
            _ = tick.tick() => {}
            _ = telemetry_rx.changed() => {}
        }
    };

    let _ = terminal.clear();
    let _ = disable_raw_mode();
    let _ = execute!(
        terminal.backend_mut(),
        LeaveAlternateScreen,
        TermClear(ClearType::All),
        MoveTo(0, 0),
        Show
    );
    let _ = terminal.backend_mut().flush();
    if force_exit {
        std::process::exit(130);
    }
    res
}

async fn apply_modal_limits(state: &mut TuiState, cmd_tx: &mpsc::Sender<ControlMessage>) {
    match state.parse_modal_limits() {
        Ok(limits) => {
            let _ = cmd_tx.send(ControlMessage::SetLimits(limits)).await;
            state.status_notice = Some("Updated live limits.".to_string());
            state.modal_error = None;
            state.editing_value = false;
            state.show_limits_modal = false;
        }
        Err(msg) => {
            state.modal_error = Some(msg);
        }
    }
}

async fn handle_key_event(
    key: KeyEvent,
    state: &mut TuiState,
    cmd_tx: &mpsc::Sender<ControlMessage>,
) -> bool {
    if state.show_limits_modal {
        if matches!(key.code, KeyCode::Char('c')) && key.modifiers.contains(KeyModifiers::CONTROL) {
            state.ctrl_c_count = state.ctrl_c_count.saturating_add(1);
            state.show_limits_modal = false;
            if state.exit_on_finish {
                if state.ctrl_c_count >= 2 {
                    return true;
                }
                let _ = cmd_tx.send(ControlMessage::Shutdown).await;
                state.status_notice =
                    Some("Stopping cleanly... (Ctrl+C again to force exit)".to_string());
                return false;
            }
            return true;
        }
        if state.editing_value {
            match key.code {
                KeyCode::Esc | KeyCode::Enter => {
                    state.editing_value = false;
                }
                KeyCode::Backspace => match state.active_field {
                    LimitField::Speed => {
                        state.speed_value.pop();
                    }
                    LimitField::Ram => {
                        state.ram_value.pop();
                    }
                    LimitField::Cpu => {
                        state.cpu_value.pop();
                    }
                    LimitField::Apply => {}
                },
                KeyCode::Char(c) if c.is_ascii_digit() || c == '.' => match state.active_field {
                    LimitField::Speed => {
                        if state.speed_unit == SpeedUnit::Unlimited {
                            state.speed_unit = SpeedUnit::Mbps;
                            state.speed_value.clear();
                        }
                        state.speed_value.push(c);
                    }
                    LimitField::Ram => state.ram_value.push(c),
                    LimitField::Cpu if c.is_ascii_digit() => state.cpu_value.push(c),
                    _ => {}
                },
                _ => {}
            }
            return false;
        }

        match key.code {
            KeyCode::Esc => {
                state.show_limits_modal = false;
                state.modal_error = None;
            }
            KeyCode::Down | KeyCode::Tab => {
                state.active_field = match state.active_field {
                    LimitField::Speed => LimitField::Ram,
                    LimitField::Ram => LimitField::Cpu,
                    LimitField::Cpu => LimitField::Apply,
                    LimitField::Apply => LimitField::Speed,
                };
            }
            KeyCode::Up | KeyCode::BackTab => {
                state.active_field = match state.active_field {
                    LimitField::Speed => LimitField::Apply,
                    LimitField::Ram => LimitField::Speed,
                    LimitField::Cpu => LimitField::Ram,
                    LimitField::Apply => LimitField::Cpu,
                };
            }
            KeyCode::Left => match state.active_field {
                LimitField::Speed => state.speed_unit = state.speed_unit.prev(),
                LimitField::Ram => state.ram_unit = state.ram_unit.toggle(),
                LimitField::Cpu => {
                    let cur = state.cpu_value.parse::<u8>().unwrap_or(80);
                    state.cpu_value = format!("{}", cur.saturating_sub(5).max(5));
                }
                LimitField::Apply => {}
            },
            KeyCode::Right => match state.active_field {
                LimitField::Speed => state.speed_unit = state.speed_unit.next(),
                LimitField::Ram => state.ram_unit = state.ram_unit.toggle(),
                LimitField::Cpu => {
                    let cur = state.cpu_value.parse::<u8>().unwrap_or(80);
                    state.cpu_value = format!("{}", (cur + 5).min(100));
                }
                LimitField::Apply => {}
            },
            KeyCode::Enter => match state.active_field {
                LimitField::Apply => apply_modal_limits(state, cmd_tx).await,
                LimitField::Speed => {
                    if state.speed_unit == SpeedUnit::Unlimited {
                        state.speed_unit = SpeedUnit::Mbps;
                    }
                    state.editing_value = true;
                }
                LimitField::Ram | LimitField::Cpu => {
                    state.editing_value = true;
                }
            },
            KeyCode::Char('a') | KeyCode::Char('A') => {
                apply_modal_limits(state, cmd_tx).await;
            }
            KeyCode::Char(c) if c.is_ascii_digit() => match state.active_field {
                LimitField::Speed => {
                    if state.speed_unit == SpeedUnit::Unlimited {
                        state.speed_unit = SpeedUnit::Mbps;
                    }
                    state.speed_value = c.to_string();
                    state.editing_value = true;
                }
                LimitField::Ram => {
                    state.ram_value = c.to_string();
                    state.editing_value = true;
                }
                LimitField::Cpu => {
                    state.cpu_value = c.to_string();
                    state.editing_value = true;
                }
                LimitField::Apply => {}
            },
            _ => {}
        }
        return false;
    }

    match key.code {
        KeyCode::Char('c') if key.modifiers.contains(KeyModifiers::CONTROL) => {
            state.ctrl_c_count = state.ctrl_c_count.saturating_add(1);
            if state.exit_on_finish {
                if state.ctrl_c_count >= 2 {
                    return true;
                }
                let _ = cmd_tx.send(ControlMessage::Shutdown).await;
                state.status_notice =
                    Some("Stopping cleanly... (Ctrl+C again to force exit)".to_string());
            } else {
                return true;
            }
        }
        KeyCode::Char('q') => return true,
        KeyCode::Char('s') => {
            let _ = cmd_tx.send(ControlMessage::Shutdown).await;
            state.status_notice = Some("Stopping cleanly & saving checkpoint...".to_string());
        }
        KeyCode::Char('p') => {
            let msg = if state.snapshot.paused {
                ControlMessage::Resume
            } else {
                ControlMessage::Pause
            };
            let _ = cmd_tx.send(msg).await;
        }
        KeyCode::Char('l') => state.open_limits_modal(),
        KeyCode::Char('r') => {
            let _ = cmd_tx.send(ControlMessage::TriggerRetry).await;
            state.status_notice = Some("Triggered retry queue.".to_string());
        }
        KeyCode::Char('e') => state.show_issues = !state.show_issues,
        _ => {}
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use ehc_core::types::{ActiveTransfer, IssueCounts, IssueSummaryItem, OperatingMode};
    use ratatui::backend::TestBackend;

    #[test]
    fn test_tui_renders_80x24_and_120x40_without_panics() {
        let snap = TelemetrySnapshot {
            mode: OperatingMode::ClientServer,
            role: NodeRole::Client,
            active_schedule: "afternoon-burst".to_string(),
            total_bytes: 1_000_000_000,
            completed_bytes: 450_000_000,
            total_files: 1000,
            completed_files: 450,
            current_speed_bps: 120 * 1024 * 1024,
            speed_history_mbps: vec![0, 0, 80, 95, 110, 120, 115, 125],
            files_per_sec: 145.5,
            raw_bytes_processed: 450_000_000,
            wire_bytes_processed: 300_000_000,
            raw_frames: 12,
            compressed_frames: 140,
            active_transfers: vec![
                ActiveTransfer {
                    path: "target/release/deps/libehcopy.rlib".to_string(),
                    lane: "LARGE".to_string(),
                    codec: "LZ4".to_string(),
                    completed_bytes: 45 * 1024 * 1024,
                    total_bytes: 100 * 1024 * 1024,
                    wire_bytes: 18 * 1024 * 1024,
                },
                ActiveTransfer {
                    path: "crates/ehc-tui/src/lib.rs (+42 files)".to_string(),
                    lane: "BATCH".to_string(),
                    codec: "ZSTD".to_string(),
                    completed_bytes: 2 * 1024 * 1024,
                    total_bytes: 2 * 1024 * 1024,
                    wire_bytes: 512 * 1024,
                },
            ],
            pair_current: 14,
            pair_total: 250,
            issue_counts: IssueCounts {
                retry: 2,
                manual: 1,
                skipped: 3,
            },
            recent_issues: vec![IssueSummaryItem {
                status: "RETRY".to_string(),
                reason: "LOCKED_SOURCE".to_string(),
                src: "/data/app.lock".to_string(),
                dst: "/backup/app.lock".to_string(),
            }],
            ..TelemetrySnapshot::default()
        };

        for (w, h) in [(80, 24), (120, 40)] {
            let backend = TestBackend::new(w, h);
            let mut terminal = Terminal::new(backend).unwrap();
            let mut state = TuiState::from_snapshot(snap.clone());

            terminal.draw(|f| render_dashboard(f, &state)).unwrap();

            state.show_issues = true;
            terminal.draw(|f| render_dashboard(f, &state)).unwrap();

            state.open_limits_modal();
            terminal.draw(|f| render_dashboard(f, &state)).unwrap();

            state.editing_value = true;
            terminal.draw(|f| render_dashboard(f, &state)).unwrap();
        }
    }

    #[test]
    fn test_limits_modal_unit_and_value_parsing() {
        let mut state = TuiState::default();
        state.open_limits_modal();
        state.speed_unit = SpeedUnit::Mbps;
        state.speed_value = "50".to_string();
        state.ram_unit = SizeUnit::Gb;
        state.ram_value = "1".to_string();
        state.cpu_value = "60".to_string();

        let parsed = state.parse_modal_limits().unwrap();
        assert_eq!(parsed.max_speed_bps, Some(50 * 1024 * 1024));
        assert_eq!(parsed.max_ram_bytes, 1024 * 1024 * 1024);
        assert_eq!(parsed.max_cpu_percent, 60);
    }
}
