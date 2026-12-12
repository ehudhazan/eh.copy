use crate::types::{parse_byte_size, parse_speed_bps, ResourceLimits};
use crate::CoreError;
use serde::{Deserialize, Serialize};
use std::path::Path;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ScheduleClockBinding {
    Source,
    Target,
    #[default]
    Strictest,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DefaultsConfig {
    #[serde(default = "default_speed_str")]
    pub max_speed: String,
    #[serde(default = "default_ram_str")]
    pub max_ram: String,
    #[serde(default = "default_cpu_percent")]
    pub max_cpu_percent: u8,
    #[serde(default)]
    pub schedule_clock: ScheduleClockBinding,
}

fn default_speed_str() -> String {
    "unlimited".to_string()
}

fn default_ram_str() -> String {
    "256MB".to_string()
}

fn default_cpu_percent() -> u8 {
    80
}

impl Default for DefaultsConfig {
    fn default() -> Self {
        Self {
            max_speed: default_speed_str(),
            max_ram: default_ram_str(),
            max_cpu_percent: default_cpu_percent(),
            schedule_clock: ScheduleClockBinding::Strictest,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScheduleRuleConfig {
    pub name: String,
    /// Start time in `HH:MM` 24-hour format.
    pub start: String,
    /// End time in `HH:MM` 24-hour format (may be `< start` for overnight wrap-around).
    pub end: String,
    pub max_speed: String,
    pub max_ram: String,
    pub max_cpu_percent: u8,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct S3FileConfig {
    pub region: Option<String>,
    pub endpoint: Option<String>,
    pub profile: Option<String>,
    pub access_key_id: Option<String>,
    pub secret_access_key: Option<String>,
    pub session_token: Option<String>,
    pub path_style: Option<bool>,
    pub storage_class: Option<String>,
    pub part_size: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct EhcopyConfig {
    #[serde(default)]
    pub defaults: DefaultsConfig,
    #[serde(default)]
    pub schedule: Vec<ScheduleRuleConfig>,
    #[serde(default)]
    pub s3: S3FileConfig,
}

/// Validated, parsed schedule rule ready for fast evaluation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompiledScheduleRule {
    pub name: String,
    /// Minutes since midnight (0..1440).
    pub start_minute: u16,
    /// Minutes since midnight (0..1440).
    pub end_minute: u16,
    pub limits: ResourceLimits,
}

impl CompiledScheduleRule {
    /// Returns true if `minute_of_day` (0..1440) falls within `[start_minute, end_minute)`.
    /// Handles overnight wrap-around when `start_minute > end_minute` (e.g., `20:00` to `08:00`).
    pub fn matches_minute(&self, minute_of_day: u16) -> bool {
        if self.start_minute == self.end_minute {
            // Full 24h window
            true
        } else if self.start_minute < self.end_minute {
            minute_of_day >= self.start_minute && minute_of_day < self.end_minute
        } else {
            // Overnight wrap-around: e.g. 20:00 (1200) .. 08:00 (480)
            minute_of_day >= self.start_minute || minute_of_day < self.end_minute
        }
    }
}

#[derive(Debug, Clone)]
pub struct CompiledConfig {
    pub default_limits: ResourceLimits,
    pub schedule_clock: ScheduleClockBinding,
    pub rules: Vec<CompiledScheduleRule>,
    pub s3: S3FileConfig,
}

impl Default for CompiledConfig {
    fn default() -> Self {
        Self {
            default_limits: ResourceLimits::default(),
            schedule_clock: ScheduleClockBinding::Strictest,
            rules: Vec::new(),
            s3: S3FileConfig::default(),
        }
    }
}

/// Parse `"HH:MM"` into minutes since midnight (`0..1440`).
pub fn parse_hhmm(input: &str) -> Result<u16, CoreError> {
    let s = input.trim();
    let (hh, mm) = s
        .split_once(':')
        .ok_or_else(|| CoreError::InvalidTime(input.to_string()))?;
    let h: u16 = hh
        .parse()
        .map_err(|_| CoreError::InvalidTime(input.to_string()))?;
    let m: u16 = mm
        .parse()
        .map_err(|_| CoreError::InvalidTime(input.to_string()))?;
    if h >= 24 || m >= 60 {
        return Err(CoreError::InvalidTime(input.to_string()));
    }
    Ok(h * 60 + m)
}

impl EhcopyConfig {
    pub fn from_toml_str(s: &str) -> Result<Self, CoreError> {
        Ok(toml::from_str(s)?)
    }

    pub fn from_file(path: &Path) -> Result<Self, CoreError> {
        let content = std::fs::read_to_string(path)?;
        Self::from_toml_str(&content)
    }

    pub fn compile(&self) -> Result<CompiledConfig, CoreError> {
        let default_limits = ResourceLimits {
            max_speed_bps: parse_speed_bps(&self.defaults.max_speed)?,
            max_ram_bytes: parse_byte_size(&self.defaults.max_ram)?,
            max_cpu_percent: self.defaults.max_cpu_percent.clamp(1, 100),
        };

        let mut rules = Vec::with_capacity(self.schedule.len());
        for rule in &self.schedule {
            let start_minute = parse_hhmm(&rule.start)?;
            let end_minute = parse_hhmm(&rule.end)?;
            let limits = ResourceLimits {
                max_speed_bps: parse_speed_bps(&rule.max_speed)?,
                max_ram_bytes: parse_byte_size(&rule.max_ram)?,
                max_cpu_percent: rule.max_cpu_percent.clamp(1, 100),
            };
            rules.push(CompiledScheduleRule {
                name: rule.name.clone(),
                start_minute,
                end_minute,
                limits,
            });
        }

        Ok(CompiledConfig {
            default_limits,
            schedule_clock: self.defaults.schedule_clock,
            rules,
            s3: self.s3.clone(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_example_toml() {
        let raw = r#"
[defaults]
max_speed = "50MB/s"
max_ram = "256MB"
max_cpu_percent = 50
schedule_clock = "strictest"

[[schedule]]
name = "afternoon-burst"
start = "14:00"
end = "16:00"
max_speed = "200MB/s"
max_ram = "512MB"
max_cpu_percent = 80

[[schedule]]
name = "overnight-full"
start = "20:00"
end = "08:00"
max_speed = "unlimited"
max_ram = "1GB"
max_cpu_percent = 95
"#;
        let cfg = EhcopyConfig::from_toml_str(raw).unwrap();
        let compiled = cfg.compile().unwrap();
        assert_eq!(compiled.schedule_clock, ScheduleClockBinding::Strictest);
        assert_eq!(
            compiled.default_limits.max_speed_bps,
            Some(50 * 1024 * 1024)
        );
        assert_eq!(compiled.rules.len(), 2);
        assert!(compiled.rules[0].matches_minute(14 * 60));
        assert!(!compiled.rules[0].matches_minute(16 * 60));
        assert!(compiled.rules[1].matches_minute(23 * 60 + 59));
        assert!(compiled.rules[1].matches_minute(0));
        assert!(compiled.rules[1].matches_minute(7 * 60 + 59));
        assert!(!compiled.rules[1].matches_minute(8 * 60));
    }
}
