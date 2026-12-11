//! Immediate-mode `ratatui` + `crossterm` pure ANSI/VT100 TUI dashboard for eh.Copy.

use crossterm::event::{self, Event, KeyCode, KeyEvent};
use crossterm::terminal::{
    disable_raw_mode, enable_raw_mode, EnterAlternateScreen, LeaveAlternateScreen,
};
use crossterm::ExecutableCommand;
use ehc_core::types::{
    parse_byte_size, parse_cpu_percent, parse_speed_bps, ControlMessage, ResourceLimits,
    TelemetrySnapshot,
};
use ratatui::backend::CrosstermBackend;
use ratatui::layout::{Constraint, Direction, Layout, Rect};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Borders, Clear, Gauge, List, ListItem, Paragraph, Sparkline};
use ratatui::{Frame, Terminal};
use std::io;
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
}

#[derive(Debug, Clone)]
pub struct TuiState {
    pub snapshot: TelemetrySnapshot,
    pub show_issues: bool,
    pub show_limits_modal: bool,
    pub active_field: LimitField,
    pub speed_input: String,
    pub ram_input: String,
    pub cpu_input: String,
    pub status_notice: Option<String>,
}

impl Default for TuiState {
    fn default() -> Self {
        Self::from_snapshot(TelemetrySnapshot::default())
    }
}

impl TuiState {
    pub fn from_snapshot(snapshot: TelemetrySnapshot) -> Self {
        let speed_input = match snapshot.active_limits.max_speed_bps {
            Some(bps) => format!("{}MB/s", (bps / (1024 * 1024)).max(1)),
            None => "unlimited".to_string(),
        };
        let ram_input = format!(
            "{}MB",
            (snapshot.active_limits.max_ram_bytes / (1024 * 1024)).max(1)
        );
        let cpu_input = format!("{}", snapshot.active_limits.max_cpu_percent);
        Self {
            snapshot,
            show_issues: false,
            show_limits_modal: false,
            active_field: LimitField::Speed,
            speed_input,
            ram_input,
            cpu_input,
            status_notice: None,
        }
    }

    pub fn open_limits_modal(&mut self) {
        self.speed_input = match self.snapshot.active_limits.max_speed_bps {
            Some(bps) => format!("{}MB/s", (bps / (1024 * 1024)).max(1)),
            None => "unlimited".to_string(),
        };
        self.ram_input = format!(
            "{}MB",
            (self.snapshot.active_limits.max_ram_bytes / (1024 * 1024)).max(1)
        );
        self.cpu_input = format!("{}", self.snapshot.active_limits.max_cpu_percent);
        self.active_field = LimitField::Speed;
        self.show_limits_modal = true;
    }

    pub fn parse_modal_limits(&self) -> Result<ResourceLimits, String> {
        let max_speed_bps =
            parse_speed_bps(&self.speed_input).map_err(|e| format!("Speed: {}", e))?;
        let max_ram_bytes = parse_byte_size(&self.ram_input).map_err(|e| format!("RAM: {}", e))?;
        let max_cpu_percent =
            parse_cpu_percent(&self.cpu_input).map_err(|e| format!("CPU: {}", e))?;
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

/// Immediate-mode dashboard renderer (redraws cleanly at any terminal size >= 80x24).
pub fn render_dashboard(frame: &mut Frame, state: &TuiState) {
    let area = frame.area();
    let snap = &state.snapshot;

    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(3), // Top bar
            Constraint::Length(4), // Sparkline throughput
            Constraint::Length(4), // Progress gauge
            Constraint::Length(3), // Resource governor
            Constraint::Min(6),    // Totals, Network/Compression, Lanes & Issues
            Constraint::Length(1), // Hotkeys footer
        ])
        .split(area);

    // 1. Top Bar: Mode | Dual Clocks | Active Schedule
    let mut badges = String::new();
    if snap.scanning {
        badges.push_str(" [SCANNING]");
    }
    if snap.paused {
        badges.push_str(" [PAUSED]");
    }
    let header_line = Line::from(vec![
        Span::styled(
            " eh.Copy ",
            Style::default()
                .fg(Color::Black)
                .bg(Color::Cyan)
                .add_modifier(Modifier::BOLD),
        ),
        Span::raw(format!(
            " | Mode: {}{} | SRC {} | DST {} | Profile: {}",
            snap.mode.as_str(),
            badges,
            snap.source_clock.format_hhmm_offset(),
            snap.target_clock.format_hhmm_offset(),
            snap.active_schedule,
        )),
    ]);
    let header =
        Paragraph::new(header_line).block(Block::default().borders(Borders::ALL).title("Status"));
    frame.render_widget(header, chunks[0]);

    // 2. Throughput Sparkline
    let speed_mbps = snap.current_speed_bps as f64 / (1024.0 * 1024.0);
    let spark_data: Vec<u64> = if snap.speed_history_mbps.is_empty() {
        vec![0]
    } else {
        snap.speed_history_mbps.clone()
    };
    let sparkline = Sparkline::default()
        .block(
            Block::default()
                .borders(Borders::ALL)
                .title(format!("Throughput: {:.1} MB/s", speed_mbps)),
        )
        .data(&spark_data)
        .style(Style::default().fg(Color::Green));
    frame.render_widget(sparkline, chunks[1]);

    // 3. Progress Gauge + Compression / ETA / Pair counter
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

    let gauge_label = if snap.scanning {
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

    // 4. Resource Governor Bar
    let speed_cap = match snap.active_limits.max_speed_bps {
        Some(bps) => format!("{} MB/s", bps / (1024 * 1024)),
        None => "unlimited".to_string(),
    };
    let gov_text = format!(
        "Speed: {:.1} MB/s (cap: {})  |  RAM Slab Pool: {} / {} MB  |  CPU Cap: {}%",
        speed_mbps,
        speed_cap,
        snap.ram_used_bytes / (1024 * 1024),
        snap.active_limits.max_ram_bytes / (1024 * 1024),
        snap.active_limits.max_cpu_percent,
    );
    let gov_widget = Paragraph::new(gov_text).block(
        Block::default()
            .borders(Borders::ALL)
            .title("Resource Governor"),
    );
    frame.render_widget(gov_widget, chunks[3]);

    // 5. Workers & Issues Pane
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
        frame.render_widget(list, chunks[4]);
    } else {
        let mut worker_lines = vec![Line::from(format!(
            "Totals: {} / {}{} copied  |  Folders: {}/{}{}  |  Files: {}/{}{}  |  Pair {}/{}",
            copied_str,
            total_str,
            plus,
            snap.completed_folders,
            snap.total_folders,
            plus,
            snap.completed_files,
            snap.total_files,
            plus,
            snap.pair_current,
            snap.pair_total,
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
            worker_lines.push(Line::from(Span::styled(
                format!(
                    "Network: {} sent over wire  (Raw: {}, Ratio: {:.2}x / -{:.1}% saved)",
                    format_bytes(snap.wire_bytes_processed),
                    format_bytes(snap.raw_bytes_processed),
                    ratio_x,
                    savings_pct,
                ),
                Style::default().fg(Color::Cyan),
            )));
        }

        worker_lines.push(Line::from(format!(
            "Lanes: Small={}  Large={}  |  Skipped/Resumed: {}  |  Issues: RETRY={} MANUAL={} SKIPPED={}  {}",
            snap.small_lane_workers,
            snap.large_lane_workers,
            snap.skipped_unchanged_files,
            snap.issue_counts.retry,
            snap.issue_counts.manual,
            snap.issue_counts.skipped,
            state.status_notice.as_deref().unwrap_or("")
        )));

        let workers = Paragraph::new(worker_lines).block(
            Block::default()
                .borders(Borders::ALL)
                .title("Transfer Totals, Network & Active Lanes"),
        );
        frame.render_widget(workers, chunks[4]);
    }

    // 6. Hotkeys Footer
    let footer = Paragraph::new(
        " [p] Pause  [l] Limits  [r] Retry  [e] Issues  [s] Stop & Save  [q] Detach",
    )
    .style(Style::default().fg(Color::Yellow));
    frame.render_widget(footer, chunks[5]);

    // Optional Modal: Live Limit Editor
    if state.show_limits_modal {
        render_limits_modal(frame, area, state);
    }
}

fn render_limits_modal(frame: &mut Frame, area: Rect, state: &TuiState) {
    let modal_w = area.width.min(54);
    let modal_h = area.height.min(11);
    let rect = Rect {
        x: area.x + area.width.saturating_sub(modal_w) / 2,
        y: area.y + area.height.saturating_sub(modal_h) / 2,
        width: modal_w,
        height: modal_h,
    };

    frame.render_widget(Clear, rect);
    let mark = |f: LimitField| if state.active_field == f { ">" } else { " " };
    let lines = vec![
        Line::from(format!(
            "{} Speed (e.g. 50MB/s or unlimited): {}",
            mark(LimitField::Speed),
            state.speed_input
        )),
        Line::from(format!(
            "{} RAM   (e.g. 256MB, 1GB):          {}",
            mark(LimitField::Ram),
            state.ram_input
        )),
        Line::from(format!(
            "{} CPU % (1-100):                    {}",
            mark(LimitField::Cpu),
            state.cpu_input
        )),
        Line::from(""),
        Line::from("[Tab] Next Field   [Enter] Apply   [Esc] Cancel"),
    ];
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
    stdout.execute(EnterAlternateScreen)?;
    let backend = CrosstermBackend::new(stdout);
    let mut terminal = Terminal::new(backend)?;

    let mut state = TuiState::from_snapshot(telemetry_rx.borrow().clone());
    let mut tick = tokio::time::interval(Duration::from_millis(250));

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
                if handle_key_event(key, &mut state, &cmd_tx).await {
                    break Ok(());
                }
            }
        }

        tokio::select! {
            _ = tick.tick() => {}
            _ = telemetry_rx.changed() => {}
        }
    };

    disable_raw_mode()?;
    terminal.backend_mut().execute(LeaveAlternateScreen)?;
    terminal.show_cursor()?;
    res
}

async fn handle_key_event(
    key: KeyEvent,
    state: &mut TuiState,
    cmd_tx: &mpsc::Sender<ControlMessage>,
) -> bool {
    if state.show_limits_modal {
        match key.code {
            KeyCode::Esc => state.show_limits_modal = false,
            KeyCode::Tab => {
                state.active_field = match state.active_field {
                    LimitField::Speed => LimitField::Ram,
                    LimitField::Ram => LimitField::Cpu,
                    LimitField::Cpu => LimitField::Speed,
                };
            }
            KeyCode::Backspace => match state.active_field {
                LimitField::Speed => {
                    state.speed_input.pop();
                }
                LimitField::Ram => {
                    state.ram_input.pop();
                }
                LimitField::Cpu => {
                    state.cpu_input.pop();
                }
            },
            KeyCode::Char(c) => match state.active_field {
                LimitField::Speed => state.speed_input.push(c),
                LimitField::Ram => state.ram_input.push(c),
                LimitField::Cpu => state.cpu_input.push(c),
            },
            KeyCode::Enter => match state.parse_modal_limits() {
                Ok(limits) => {
                    let _ = cmd_tx.send(ControlMessage::SetLimits(limits)).await;
                    state.status_notice = Some("Updated live limits.".to_string());
                    state.show_limits_modal = false;
                }
                Err(msg) => {
                    state.status_notice = Some(msg);
                }
            },
            _ => {}
        }
        return false;
    }

    match key.code {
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
    use ehc_core::types::{IssueCounts, IssueSummaryItem, OperatingMode};
    use ratatui::backend::TestBackend;

    #[test]
    fn test_tui_renders_80x24_and_120x40_without_panics() {
        let snap = TelemetrySnapshot {
            mode: OperatingMode::Batch,
            active_schedule: "afternoon-burst".to_string(),
            total_bytes: 1_000_000_000,
            completed_bytes: 450_000_000,
            total_files: 1000,
            completed_files: 450,
            current_speed_bps: 120 * 1024 * 1024,
            speed_history_mbps: vec![80, 95, 110, 120, 115, 125],
            files_per_sec: 145.5,
            raw_bytes_processed: 450_000_000,
            wire_bytes_processed: 300_000_000,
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
        }
    }
}
