/// Linux cgroup v2 resource limits detected on startup.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CgroupLimits {
    pub memory_max_bytes: Option<u64>,
    pub cpu_max_percent: Option<u8>,
}

impl CgroupLimits {
    /// Detect cgroup v2 limits on Linux (`/sys/fs/cgroup/memory.max` and `cpu.max`).
    /// Returns empty limits on non-Linux or when running outside a constrained cgroup.
    pub fn detect() -> Self {
        #[cfg(target_os = "linux")]
        {
            let memory_max_bytes = std::fs::read_to_string("/sys/fs/cgroup/memory.max")
                .ok()
                .and_then(|s| parse_cgroup_memory_max(&s));

            let host_cores = std::thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(1)
                .max(1);

            let cpu_max_percent = std::fs::read_to_string("/sys/fs/cgroup/cpu.max")
                .ok()
                .and_then(|s| parse_cgroup_cpu_max(&s, host_cores));

            Self {
                memory_max_bytes,
                cpu_max_percent,
            }
        }

        #[cfg(not(target_os = "linux"))]
        {
            Self::default()
        }
    }
}

/// Parse `/sys/fs/cgroup/memory.max` content (either `"max"` or integer bytes).
pub fn parse_cgroup_memory_max(content: &str) -> Option<u64> {
    let trimmed = content.trim();
    if trimmed.is_empty() || trimmed == "max" {
        return None;
    }
    trimmed.parse::<u64>().ok().filter(|&v| v > 0)
}

/// Parse `/sys/fs/cgroup/cpu.max` content (`"<quota> <period>"`, e.g. `"200000 100000"`).
/// Returns effective CPU percentage ceiling (1..=100) relative to `host_cores`.
pub fn parse_cgroup_cpu_max(content: &str, host_cores: usize) -> Option<u8> {
    let mut parts = content.split_whitespace();
    let quota_str = parts.next()?;
    let period_str = parts.next()?;
    if quota_str == "max" {
        return None;
    }
    let quota: u64 = quota_str.parse().ok()?;
    let period: u64 = period_str.parse().ok()?;
    if period == 0 || host_cores == 0 {
        return None;
    }
    let allowed_cores = (quota as f64) / (period as f64);
    let pct = ((allowed_cores / host_cores as f64) * 100.0).floor() as u64;
    Some(pct.clamp(1, 100) as u8)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_cgroup_v2() {
        assert_eq!(parse_cgroup_memory_max("max\n"), None);
        assert_eq!(parse_cgroup_memory_max("536870912\n"), Some(536_870_912));

        assert_eq!(parse_cgroup_cpu_max("max 100000\n", 8), None);
        // 2 cores out of 8 host cores => 25%
        assert_eq!(parse_cgroup_cpu_max("200000 100000\n", 8), Some(25));
        // 4 cores out of 4 host cores => 100%
        assert_eq!(parse_cgroup_cpu_max("400000 100000\n", 4), Some(100));
    }
}
