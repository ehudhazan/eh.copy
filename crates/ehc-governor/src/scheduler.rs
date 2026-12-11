use chrono::Timelike;
use ehc_core::config::{CompiledConfig, ScheduleClockBinding};
use ehc_core::types::{ClockInfo, ResourceLimits};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActiveSchedule {
    pub name: String,
    pub limits: ResourceLimits,
}

/// Evaluates `CompiledConfig` time-range schedules against source and target clocks.
pub struct ScheduleEvaluator;

impl ScheduleEvaluator {
    fn minute_of_day(clock: ClockInfo) -> Option<u16> {
        let dt = clock.to_fixed_offset()?;
        Some((dt.hour() * 60 + dt.minute()) as u16)
    }

    fn eval_single_clock(config: &CompiledConfig, clock: ClockInfo) -> ActiveSchedule {
        let Some(minute) = Self::minute_of_day(clock) else {
            return ActiveSchedule {
                name: "default".to_string(),
                limits: config.default_limits,
            };
        };

        for rule in &config.rules {
            if rule.matches_minute(minute) {
                return ActiveSchedule {
                    name: rule.name.clone(),
                    limits: rule.limits,
                };
            }
        }

        ActiveSchedule {
            name: "default".to_string(),
            limits: config.default_limits,
        }
    }

    /// Evaluate the active schedule given source and target local wall clocks.
    pub fn evaluate(
        config: &CompiledConfig,
        source_clock: ClockInfo,
        target_clock: ClockInfo,
    ) -> ActiveSchedule {
        match config.schedule_clock {
            ScheduleClockBinding::Source => Self::eval_single_clock(config, source_clock),
            ScheduleClockBinding::Target => Self::eval_single_clock(config, target_clock),
            ScheduleClockBinding::Strictest => {
                let src = Self::eval_single_clock(config, source_clock);
                let dst = Self::eval_single_clock(config, target_clock);
                let combined = src.limits.strictest(dst.limits);
                let name = if src.name == dst.name {
                    src.name
                } else {
                    format!("{}|{} (strictest)", src.name, dst.name)
                };
                ActiveSchedule {
                    name,
                    limits: combined,
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{FixedOffset, TimeZone};
    use ehc_core::config::EhcopyConfig;

    fn make_clock(hour: u32, min: u32, offset_hours: i32) -> ClockInfo {
        let offset = FixedOffset::east_opt(offset_hours * 3600).unwrap();
        let dt = offset.with_ymd_and_hms(2026, 12, 11, hour, min, 0).unwrap();
        ClockInfo {
            unix_secs: dt.timestamp(),
            utc_offset_secs: offset_hours * 3600,
        }
    }

    #[test]
    fn test_schedule_boundaries_overnight_and_timezones() {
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
        let cfg = EhcopyConfig::from_toml_str(raw).unwrap().compile().unwrap();

        // Both in afternoon-burst (14:00 inclusive)
        let c14 = make_clock(14, 0, 2);
        let res = ScheduleEvaluator::evaluate(&cfg, c14, c14);
        assert_eq!(res.name, "afternoon-burst");
        assert_eq!(res.limits.max_speed_bps, Some(200 * 1024 * 1024));

        // 16:00 exclusive -> falls back to default
        let c16 = make_clock(16, 0, 2);
        let res = ScheduleEvaluator::evaluate(&cfg, c16, c16);
        assert_eq!(res.name, "default");
        assert_eq!(res.limits.max_speed_bps, Some(50 * 1024 * 1024));

        // Overnight wrap-around: 23:30 and 03:15 -> overnight-full
        let c2330 = make_clock(23, 30, 2);
        let c0315 = make_clock(3, 15, -5);
        let res = ScheduleEvaluator::evaluate(&cfg, c2330, c0315);
        assert_eq!(res.name, "overnight-full");
        assert_eq!(res.limits.max_speed_bps, None);

        // Cross-timezone strictest: SRC at 21:00+02:00 (overnight-full = unlimited),
        // DST at 14:00-05:00 (afternoon-burst = 200MB/s) -> strictest picks 200MB/s, 512MB, 80%
        let src_night = make_clock(21, 0, 2);
        let dst_afternoon = make_clock(14, 0, -5);
        let res = ScheduleEvaluator::evaluate(&cfg, src_night, dst_afternoon);
        assert_eq!(res.limits.max_speed_bps, Some(200 * 1024 * 1024));
        assert_eq!(res.limits.max_ram_bytes, 512 * 1024 * 1024);
        assert_eq!(res.limits.max_cpu_percent, 80);
    }
}
