use crate::CoreError;
use chrono::{DateTime, FixedOffset, Local};
use serde::{Deserialize, Serialize};

/// Authoritative 1-byte wire codec identifier.
/// The receiver NEVER guesses decompression from file extensions or content.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[repr(u8)]
pub enum CodecId {
    /// Payload bytes are written verbatim without decompression.
    Raw = 0,
    /// Payload is an LZ4-compressed block/frame.
    Lz4 = 1,
    /// Payload is a Zstd-compressed frame.
    Zstd = 2,
}

impl TryFrom<u8> for CodecId {
    type Error = CoreError;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            0 => Ok(Self::Raw),
            1 => Ok(Self::Lz4),
            2 => Ok(Self::Zstd),
            other => Err(CoreError::InvalidCodec(other)),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum OperatingMode {
    Standalone,
    ClientServer,
    S3,
    Batch,
    Manifest,
}

impl OperatingMode {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Standalone => "STANDALONE",
            Self::ClientServer => "CLIENT-SERVER",
            Self::S3 => "S3",
            Self::Batch => "BATCH",
            Self::Manifest => "MANIFEST",
        }
    }
}

/// Core copy engine configuration options.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CopyOptions {
    pub sync: bool,
    pub verify: bool,
    pub preserve_meta: bool,
    pub dereference_links: bool,
    /// Resume from a previous stopped session using `<state_dir>/checkpoint.redb`.
    pub resume: bool,
    /// Files smaller than this threshold go to the Small-File Lane (default 256 KiB).
    pub small_file_threshold: u64,
    /// Large-file chunk size in bytes (default 2 MiB).
    pub chunk_size: usize,
    /// Entry count threshold at which directory scan spills to redb (default 100,000).
    pub spill_threshold: usize,
}

impl Default for CopyOptions {
    fn default() -> Self {
        Self {
            sync: false,
            verify: false,
            preserve_meta: false,
            dereference_links: false,
            resume: false,
            small_file_threshold: 256 * 1024,
            chunk_size: 2 * 1024 * 1024,
            spill_threshold: 100_000,
        }
    }
}

/// Active resource governor caps.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResourceLimits {
    /// Maximum throughput in bytes per second (`None` = unlimited).
    pub max_speed_bps: Option<u64>,
    /// Maximum RAM buffer slab pool size in bytes.
    pub max_ram_bytes: u64,
    /// Maximum CPU usage percentage (1..=100).
    pub max_cpu_percent: u8,
}

impl Default for ResourceLimits {
    fn default() -> Self {
        Self {
            max_speed_bps: None,
            max_ram_bytes: 512 * 1024 * 1024,
            max_cpu_percent: 80,
        }
    }
}

impl ResourceLimits {
    /// Returns the stricter (minimum) limit of two `ResourceLimits`.
    pub fn strictest(self, other: Self) -> Self {
        let max_speed_bps = match (self.max_speed_bps, other.max_speed_bps) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (Some(a), None) => Some(a),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        };
        Self {
            max_speed_bps,
            max_ram_bytes: self.max_ram_bytes.min(other.max_ram_bytes),
            max_cpu_percent: self.max_cpu_percent.min(other.max_cpu_percent).max(1),
        }
    }
}

/// Wall-clock time + UTC offset exchanged between peers for dual clocks and schedules.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClockInfo {
    pub unix_secs: i64,
    pub utc_offset_secs: i32,
}

impl ClockInfo {
    pub fn now_local() -> Self {
        let now: DateTime<Local> = Local::now();
        Self {
            unix_secs: now.timestamp(),
            utc_offset_secs: now.offset().local_minus_utc(),
        }
    }

    pub fn to_fixed_offset(&self) -> Option<DateTime<FixedOffset>> {
        let offset = FixedOffset::east_opt(self.utc_offset_secs)?;
        DateTime::from_timestamp(self.unix_secs, 0).map(|utc| utc.with_timezone(&offset))
    }

    pub fn advance_secs(&self, secs: i64) -> Self {
        Self {
            unix_secs: self.unix_secs.saturating_add(secs),
            utc_offset_secs: self.utc_offset_secs,
        }
    }

    pub fn format_hhmm_offset(&self) -> String {
        if let Some(dt) = self.to_fixed_offset() {
            dt.format("%H:%M %:z").to_string()
        } else {
            "--:-- +00:00".to_string()
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct IssueCounts {
    pub retry: u64,
    pub manual: u64,
    pub skipped: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IssueSummaryItem {
    pub status: String,
    pub reason: String,
    pub src: String,
    pub dst: String,
}

/// Role of the current eh.Copy process for TUI/telemetry badges.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum NodeRole {
    #[default]
    Standalone,
    Client,
    Server,
    S3,
}

impl NodeRole {
    pub fn as_str(&self) -> &'static str {
        match self {
            NodeRole::Standalone => "LOCAL",
            NodeRole::Client => "CLIENT",
            NodeRole::Server => "SERVER",
            NodeRole::S3 => "S3",
        }
    }
}

/// An in-flight file or micro-batch transfer displayed in the TUI Active Transfers pane.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ActiveTransfer {
    pub path: String,
    pub lane: String,
    pub codec: String,
    pub completed_bytes: u64,
    pub total_bytes: u64,
    pub wire_bytes: u64,
}

/// Immutable telemetry snapshot pushed at 4 Hz to TUI, IPC clients, `--json`, and peer control stream.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TelemetrySnapshot {
    pub mode: OperatingMode,
    #[serde(default)]
    pub role: NodeRole,
    pub source_clock: ClockInfo,
    pub target_clock: ClockInfo,
    pub active_schedule: String,
    pub total_bytes: u64,
    pub completed_bytes: u64,
    pub total_files: u64,
    pub completed_files: u64,
    pub total_folders: u64,
    pub completed_folders: u64,
    pub skipped_unchanged_files: u64,
    pub current_speed_bps: u64,
    pub speed_history_mbps: Vec<u64>,
    pub files_per_sec: f64,
    pub raw_bytes_processed: u64,
    pub wire_bytes_processed: u64,
    #[serde(default)]
    pub raw_frames: u64,
    #[serde(default)]
    pub compressed_frames: u64,
    #[serde(default)]
    pub active_connections: u64,
    #[serde(default)]
    pub active_transfers: Vec<ActiveTransfer>,
    #[serde(default)]
    pub copy_options: CopyOptions,
    #[serde(default)]
    pub max_parallel_lanes: u32,
    pub active_limits: ResourceLimits,
    pub ram_used_bytes: u64,
    pub cpu_percent: u8,
    pub small_lane_workers: u32,
    pub large_lane_workers: u32,
    pub pair_current: u64,
    pub pair_total: u64,
    pub scanning: bool,
    pub paused: bool,
    pub finished: bool,
    pub eta_secs: Option<u64>,
    pub issue_counts: IssueCounts,
    pub recent_issues: Vec<IssueSummaryItem>,
}

impl Default for TelemetrySnapshot {
    fn default() -> Self {
        let now = ClockInfo::now_local();
        Self {
            mode: OperatingMode::Standalone,
            role: NodeRole::Standalone,
            source_clock: now,
            target_clock: now,
            active_schedule: "default".to_string(),
            total_bytes: 0,
            completed_bytes: 0,
            total_files: 0,
            completed_files: 0,
            total_folders: 0,
            completed_folders: 0,
            skipped_unchanged_files: 0,
            current_speed_bps: 0,
            speed_history_mbps: Vec::new(),
            files_per_sec: 0.0,
            raw_bytes_processed: 0,
            wire_bytes_processed: 0,
            raw_frames: 0,
            compressed_frames: 0,
            active_connections: 0,
            active_transfers: Vec::new(),
            copy_options: CopyOptions::default(),
            max_parallel_lanes: 0,
            active_limits: ResourceLimits::default(),
            ram_used_bytes: 0,
            cpu_percent: 0,
            small_lane_workers: 0,
            large_lane_workers: 0,
            pair_current: 1,
            pair_total: 1,
            scanning: false,
            paused: false,
            finished: false,
            eta_secs: None,
            issue_counts: IssueCounts::default(),
            recent_issues: Vec::new(),
        }
    }
}

/// Unified control channel messages shared by both `ehc-net` (QUIC) and `ehc-ipc` (local attach).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ControlMessage {
    Subscribe,
    Telemetry(Box<TelemetrySnapshot>),
    SetLimits(ResourceLimits),
    Pause,
    Resume,
    TriggerRetry,
    ClockSync(ClockInfo),
    CreditGrant { bytes: u64, chunks: u32 },
    Shutdown,
}

/// Parsed `ehcopy://<HOST>:<PORT>/<SUBPATH>` remote target.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemoteTarget {
    pub host: String,
    pub port: u16,
    pub subpath: String,
}

impl RemoteTarget {
    pub const SCHEME: &'static str = "ehcopy://";

    pub fn is_remote(s: &str) -> bool {
        s.starts_with(Self::SCHEME)
    }

    pub fn parse(s: &str) -> Result<Self, CoreError> {
        let rest = s
            .strip_prefix(Self::SCHEME)
            .ok_or_else(|| CoreError::InvalidRemoteUrl(s.to_string()))?;

        let (host_port, subpath) = match rest.find('/') {
            Some(idx) => (&rest[..idx], rest[idx + 1..].to_string()),
            None => (rest, String::new()),
        };

        if host_port.is_empty() {
            return Err(CoreError::InvalidRemoteUrl(s.to_string()));
        }

        // Support IPv6 [::1]:9000 as well as host:port
        let (host, port_str) = if let Some(stripped) = host_port.strip_prefix('[') {
            let end_bracket = stripped
                .find(']')
                .ok_or_else(|| CoreError::InvalidRemoteUrl(s.to_string()))?;
            let host = &stripped[..end_bracket];
            let after = &stripped[end_bracket + 1..];
            let port_str = after
                .strip_prefix(':')
                .ok_or_else(|| CoreError::InvalidRemoteUrl(s.to_string()))?;
            (host, port_str)
        } else {
            host_port
                .rsplit_once(':')
                .ok_or_else(|| CoreError::InvalidRemoteUrl(s.to_string()))?
        };

        let port: u16 = port_str
            .parse()
            .map_err(|_| CoreError::InvalidRemoteUrl(s.to_string()))?;

        if host.is_empty() {
            return Err(CoreError::InvalidRemoteUrl(s.to_string()));
        }

        Ok(Self {
            host: host.to_string(),
            port,
            subpath,
        })
    }

    pub fn socket_addr_str(&self) -> String {
        if self.host.contains(':') {
            format!("[{}]:{}", self.host, self.port)
        } else {
            format!("{}:{}", self.host, self.port)
        }
    }
}

/// Parsed `s3://<BUCKET>[/<PREFIX>]` destination target.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct S3Target {
    pub bucket: String,
    /// Normalized prefix without leading slash (may be empty for bucket root).
    pub prefix: String,
    /// True if the original URL ended with `/` or pointed to bucket root (directory-style prefix).
    pub trailing_slash: bool,
}

impl S3Target {
    pub const SCHEME: &'static str = "s3://";

    pub fn is_s3(s: &str) -> bool {
        s.starts_with(Self::SCHEME)
    }

    pub fn parse(s: &str) -> Result<Self, CoreError> {
        let rest = s
            .strip_prefix(Self::SCHEME)
            .ok_or_else(|| CoreError::InvalidS3Url(s.to_string()))?;

        if rest.is_empty() {
            return Err(CoreError::InvalidS3Url(s.to_string()));
        }

        let (bucket, raw_prefix) = match rest.find('/') {
            Some(idx) => (&rest[..idx], &rest[idx + 1..]),
            None => (rest, ""),
        };

        if bucket.is_empty() || bucket.chars().any(|c| c.is_whitespace()) {
            return Err(CoreError::InvalidS3Url(s.to_string()));
        }

        let trailing_slash = raw_prefix.is_empty() || raw_prefix.ends_with('/');
        let prefix = raw_prefix.trim_matches('/').to_string();

        Ok(Self {
            bucket: bucket.to_string(),
            prefix,
            trailing_slash,
        })
    }

    /// Build an S3 object key for a relative path inside a directory copy.
    pub fn object_key_for_dir_entry(&self, rel_path: &str) -> String {
        let norm_rel = rel_path.replace('\\', "/");
        let norm_rel = norm_rel.trim_start_matches('/');
        if self.prefix.is_empty() {
            norm_rel.to_string()
        } else if norm_rel.is_empty() {
            self.prefix.clone()
        } else {
            format!("{}/{}", self.prefix, norm_rel)
        }
    }

    /// Build an S3 object key for a single-file copy.
    /// If the target ended with `/` or had no prefix (bucket root), appends `file_name`;
    /// otherwise treats `self.prefix` as the exact destination object key.
    pub fn object_key_for_single_file(&self, file_name: &str) -> String {
        let norm_name = file_name.replace('\\', "/");
        let norm_name = norm_name.trim_start_matches('/');
        if self.prefix.is_empty() {
            norm_name.to_string()
        } else if self.trailing_slash {
            format!("{}/{}", self.prefix, norm_name)
        } else {
            self.prefix.clone()
        }
    }

    /// Format a full `s3://<bucket>/<key>` URI for telemetry, checkpoints, and manifests.
    pub fn uri_for_key(&self, key: &str) -> String {
        format!("s3://{}/{}", self.bucket, key.trim_start_matches('/'))
    }
}

/// Parse byte size strings like `"256MB"`, `"512M"`, `"1GB"`, `"64KB"`, `"1048576"`.
pub fn parse_byte_size(input: &str) -> Result<u64, CoreError> {
    let s = input.trim();
    if s.is_empty() {
        return Err(CoreError::InvalidSize(input.to_string()));
    }
    let upper = s.to_ascii_uppercase();
    let (num_str, mult): (&str, u64) = if let Some(n) = upper.strip_suffix("TIB") {
        (n, 1024 * 1024 * 1024 * 1024)
    } else if let Some(n) = upper.strip_suffix("TB") {
        (n, 1024 * 1024 * 1024 * 1024)
    } else if let Some(n) = upper.strip_suffix("GIB") {
        (n, 1024 * 1024 * 1024)
    } else if let Some(n) = upper.strip_suffix("GB") {
        (n, 1024 * 1024 * 1024)
    } else if let Some(n) = upper.strip_suffix("MIB") {
        (n, 1024 * 1024)
    } else if let Some(n) = upper.strip_suffix("MB") {
        (n, 1024 * 1024)
    } else if let Some(n) = upper.strip_suffix("KIB") {
        (n, 1024)
    } else if let Some(n) = upper.strip_suffix("KB") {
        (n, 1024)
    } else if let Some(n) = upper.strip_suffix('T') {
        (n, 1024 * 1024 * 1024 * 1024)
    } else if let Some(n) = upper.strip_suffix('G') {
        (n, 1024 * 1024 * 1024)
    } else if let Some(n) = upper.strip_suffix('M') {
        (n, 1024 * 1024)
    } else if let Some(n) = upper.strip_suffix('K') {
        (n, 1024)
    } else if let Some(n) = upper.strip_suffix('B') {
        (n, 1)
    } else {
        (upper.as_str(), 1)
    };

    let val: f64 = num_str
        .trim()
        .parse()
        .map_err(|_| CoreError::InvalidSize(input.to_string()))?;
    if !val.is_finite() || val < 0.0 {
        return Err(CoreError::InvalidSize(input.to_string()));
    }
    Ok((val * mult as f64) as u64)
}

/// Parse speed strings like `"50MB/s"`, `"200MB/s"`, `"unlimited"`, `"0"`.
pub fn parse_speed_bps(input: &str) -> Result<Option<u64>, CoreError> {
    let s = input.trim();
    if s.eq_ignore_ascii_case("unlimited") || s == "0" {
        return Ok(None);
    }
    let stripped = s
        .strip_suffix("/s")
        .or_else(|| s.strip_suffix("/S"))
        .unwrap_or(s);
    let bps = parse_byte_size(stripped)?;
    if bps == 0 {
        Ok(None)
    } else {
        Ok(Some(bps))
    }
}

/// Parse CPU percentage strings like `"50%"` or `"50"`.
pub fn parse_cpu_percent(input: &str) -> Result<u8, CoreError> {
    let s = input.trim().trim_end_matches('%').trim();
    let val: u8 = s
        .parse()
        .map_err(|_| CoreError::InvalidSize(input.to_string()))?;
    if val == 0 || val > 100 {
        return Err(CoreError::InvalidSize(input.to_string()));
    }
    Ok(val)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_sizes_and_speeds() {
        assert_eq!(parse_byte_size("256MB").unwrap(), 256 * 1024 * 1024);
        assert_eq!(parse_byte_size("512M").unwrap(), 512 * 1024 * 1024);
        assert_eq!(parse_byte_size("1GB").unwrap(), 1024 * 1024 * 1024);
        assert_eq!(parse_speed_bps("50MB/s").unwrap(), Some(50 * 1024 * 1024));
        assert_eq!(parse_speed_bps("unlimited").unwrap(), None);
        assert_eq!(parse_cpu_percent("50%").unwrap(), 50);
    }

    #[test]
    fn test_parse_remote_target() {
        let t = RemoteTarget::parse("ehcopy://10.0.0.5:9000/backup/dir").unwrap();
        assert_eq!(t.host, "10.0.0.5");
        assert_eq!(t.port, 9000);
        assert_eq!(t.subpath, "backup/dir");

        let v6 = RemoteTarget::parse("ehcopy://[::1]:9000/sub").unwrap();
        assert_eq!(v6.host, "::1");
        assert_eq!(v6.port, 9000);
        assert_eq!(v6.subpath, "sub");
    }

    #[test]
    fn test_parse_s3_target() {
        let root = S3Target::parse("s3://my-bucket").unwrap();
        assert_eq!(root.bucket, "my-bucket");
        assert_eq!(root.prefix, "");
        assert!(root.trailing_slash);
        assert_eq!(root.object_key_for_single_file("a.txt"), "a.txt");
        assert_eq!(root.object_key_for_dir_entry("sub\\a.txt"), "sub/a.txt");

        let dir = S3Target::parse("s3://my-bucket/backups/app/").unwrap();
        assert_eq!(dir.bucket, "my-bucket");
        assert_eq!(dir.prefix, "backups/app");
        assert!(dir.trailing_slash);
        assert_eq!(dir.object_key_for_single_file("a.txt"), "backups/app/a.txt");
        assert_eq!(
            dir.object_key_for_dir_entry("sub/a.txt"),
            "backups/app/sub/a.txt"
        );

        let exact = S3Target::parse("s3://my-bucket/backups/exact.bin").unwrap();
        assert!(!exact.trailing_slash);
        assert_eq!(
            exact.object_key_for_single_file("ignored.bin"),
            "backups/exact.bin"
        );
        assert_eq!(
            exact.uri_for_key("backups/exact.bin"),
            "s3://my-bucket/backups/exact.bin"
        );

        assert!(S3Target::parse("s3://").is_err());
        assert!(S3Target::parse("s3:///key").is_err());
        assert!(S3Target::parse("http://bucket/key").is_err());
    }

    #[test]
    fn test_strictest_limits() {
        let a = ResourceLimits {
            max_speed_bps: Some(100),
            max_ram_bytes: 512,
            max_cpu_percent: 80,
        };
        let b = ResourceLimits {
            max_speed_bps: None,
            max_ram_bytes: 256,
            max_cpu_percent: 50,
        };
        assert_eq!(
            a.strictest(b),
            ResourceLimits {
                max_speed_bps: Some(100),
                max_ram_bytes: 256,
                max_cpu_percent: 50,
            }
        );
    }
}
