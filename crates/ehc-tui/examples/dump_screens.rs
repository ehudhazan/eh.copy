use chrono::{FixedOffset, TimeZone};
use ehc_core::types::{
    ClockInfo, IssueCounts, IssueSummaryItem, OperatingMode, ResourceLimits, TelemetrySnapshot,
};
use ehc_tui::{render_dashboard, TuiState};
use ratatui::backend::TestBackend;
use ratatui::style::{Color, Modifier};
use ratatui::Terminal;

fn color_name(c: Color) -> &'static str {
    match c {
        Color::Reset => "reset",
        Color::Black => "black",
        Color::Red => "red",
        Color::Green => "green",
        Color::Yellow => "yellow",
        Color::Blue => "blue",
        Color::Magenta => "magenta",
        Color::Cyan => "cyan",
        Color::Gray => "gray",
        Color::White => "white",
        _ => "white",
    }
}

fn dump_state(name: &str, state: &TuiState, width: u16, height: u16) {
    let backend = TestBackend::new(width, height);
    let mut terminal = Terminal::new(backend).unwrap();
    terminal.draw(|f| render_dashboard(f, state)).unwrap();
    let buf = terminal.backend().buffer();

    println!("===SCREEN:{} {}x{}===", name, width, height);
    for y in 0..height {
        let mut row = String::new();
        for x in 0..width {
            let cell = &buf[(x, y)];
            let bold = if cell.modifier.contains(Modifier::BOLD) {
                "1"
            } else {
                "0"
            };
            let sym = cell.symbol().replace(['\t', '\n'], " ");
            if x > 0 {
                row.push('\x1f');
            }
            row.push_str(&format!(
                "{}\x1e{}\x1e{}\x1e{}",
                sym,
                color_name(cell.fg),
                color_name(cell.bg),
                bold
            ));
        }
        println!("{}", row);
    }
}

fn make_clock(hour: u32, min: u32, offset_h: i32) -> ClockInfo {
    let off = FixedOffset::east_opt(offset_h * 3600).unwrap();
    let dt = off.with_ymd_and_hms(2026, 12, 11, hour, min, 0).unwrap();
    ClockInfo {
        unix_secs: dt.timestamp(),
        utc_offset_secs: offset_h * 3600,
    }
}

fn main() {
    let snap = TelemetrySnapshot {
        mode: OperatingMode::ClientServer,
        source_clock: make_clock(14, 15, 2),
        target_clock: make_clock(7, 15, -5),
        active_schedule: "afternoon-burst".to_string(),
        total_bytes: 12_800_000_000,
        completed_bytes: 8_448_000_000,
        total_files: 12_500,
        completed_files: 8_240,
        total_folders: 312,
        completed_folders: 218,
        skipped_unchanged_files: 412,
        current_speed_bps: 184 * 1024 * 1024,
        speed_history_mbps: vec![
            48, 52, 50, 49, 51, 50, 62, 95, 130, 158, 172, 180, 176, 185, 192, 188, 179, 184, 190,
            195, 187, 182, 178, 186, 191, 184, 189, 193, 185, 184, 188, 192, 187, 181, 186, 190,
            184, 188, 194, 186, 182, 189, 191, 185, 183, 187, 190, 184, 186, 188,
        ],
        files_per_sec: 342.8,
        raw_bytes_processed: 8_448_000_000,
        wire_bytes_processed: 5_237_760_000,
        raw_frames: 42,
        compressed_frames: 318,
        active_connections: 1,
        active_transfers: Vec::new(),
        copy_options: ehc_core::types::CopyOptions::default(),
        max_parallel_lanes: 8,
        role: ehc_core::types::NodeRole::Client,
        active_limits: ResourceLimits {
            max_speed_bps: Some(200 * 1024 * 1024),
            max_ram_bytes: 512 * 1024 * 1024,
            max_cpu_percent: 80,
        },
        ram_used_bytes: 320 * 1024 * 1024,
        cpu_percent: 64,
        small_lane_workers: 4,
        large_lane_workers: 4,
        pair_current: 14,
        pair_total: 250,
        scanning: false,
        paused: false,
        finished: false,
        eta_secs: Some(23),
        issue_counts: IssueCounts {
            retry: 2,
            manual: 1,
            skipped: 1,
        },
        recent_issues: vec![
            IssueSummaryItem {
                status: "RETRY".to_string(),
                reason: "LOCKED_SOURCE".to_string(),
                src: "/data/db/app.lock".to_string(),
                dst: r"D:\backup\db\app.lock".to_string(),
            },
            IssueSummaryItem {
                status: "RETRY".to_string(),
                reason: "CHANGED_DURING_READ".to_string(),
                src: "/data/logs/live.log".to_string(),
                dst: r"D:\backup\logs\live.log".to_string(),
            },
            IssueSummaryItem {
                status: "MANUAL".to_string(),
                reason: "ILLEGAL_WIN_CHARS".to_string(),
                src: "/data/notes/a:b.txt".to_string(),
                dst: r"D:\backup\notes\a:b.txt".to_string(),
            },
            IssueSummaryItem {
                status: "SKIPPED".to_string(),
                reason: "UNSUPPORTED_SYMLINK".to_string(),
                src: "/data/current".to_string(),
                dst: r"D:\backup\current".to_string(),
            },
        ],
    };

    let state_main = TuiState::from_snapshot(snap.clone());
    dump_state("tui-dashboard", &state_main, 108, 25);

    let mut snap_streaming = snap.clone();
    snap_streaming.scanning = true;
    let state_streaming = TuiState::from_snapshot(snap_streaming);
    dump_state("tui-streaming", &state_streaming, 108, 25);

    let mut state_modal = TuiState::from_snapshot(snap.clone());
    state_modal.open_limits_modal();
    dump_state("tui-limits-modal", &state_modal, 108, 25);

    let mut state_issues = TuiState::from_snapshot(snap);
    state_issues.show_issues = true;
    dump_state("tui-issues-pane", &state_issues, 108, 25);
}
