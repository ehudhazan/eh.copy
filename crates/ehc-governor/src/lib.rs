//! Unified resource governor: Buffer Slab Pool, Token-Bucket bandwidth limiter,
//! bounded Rayon CPU governor, Linux cgroup v2 reader, and dual-clock time-range scheduler.

pub mod bandwidth;
pub mod cgroup;
pub mod cpu;
pub mod scheduler;
pub mod slab;

use ehc_core::types::ResourceLimits;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::watch;

pub use bandwidth::TokenBucket;
pub use cgroup::CgroupLimits;
pub use cpu::CpuGovernor;
pub use scheduler::{ActiveSchedule, ScheduleEvaluator};
pub use slab::{BufferSlabPool, SlabGuard};

/// Unified resource governor enforcing RAM slab pool, network/disk speed, CPU cap,
/// pause/resume state, and immutable local safety ceilings (including cgroup v2).
pub struct ResourceGovernor {
    pub slab_pool: Arc<BufferSlabPool>,
    pub bandwidth: Arc<TokenBucket>,
    pub cpu: Arc<CpuGovernor>,
    hard_ceiling: Mutex<ResourceLimits>,
    active_limits: Mutex<ResourceLimits>,
    paused: AtomicBool,
    pause_tx: watch::Sender<bool>,
    pause_rx: watch::Receiver<bool>,
}

impl ResourceGovernor {
    /// Create a new governor with initial limits, optional hard safety ceiling, and slab size.
    /// Automatically reads Linux cgroup v2 limits and incorporates them into the hard ceiling.
    pub fn new(
        initial_limits: ResourceLimits,
        explicit_ceiling: Option<ResourceLimits>,
        slab_size: usize,
    ) -> Arc<Self> {
        let cgroup = CgroupLimits::detect();
        let mut ceiling = explicit_ceiling.unwrap_or(ResourceLimits {
            max_speed_bps: None,
            max_ram_bytes: u64::MAX,
            max_cpu_percent: 100,
        });

        if let Some(cg_mem) = cgroup.memory_max_bytes {
            // Reserve 20% headroom under cgroup memory.max to prevent OOM kills
            let safe_mem = (cg_mem * 80) / 100;
            ceiling.max_ram_bytes = ceiling.max_ram_bytes.min(safe_mem.max(slab_size as u64));
        }
        if let Some(cg_cpu) = cgroup.cpu_max_percent {
            ceiling.max_cpu_percent = ceiling.max_cpu_percent.min(cg_cpu).max(1);
        }

        let effective = initial_limits.strictest(ceiling);
        let slab_pool = BufferSlabPool::new(slab_size, effective.max_ram_bytes);
        let bandwidth = TokenBucket::new(effective.max_speed_bps);
        let cpu = CpuGovernor::new(effective.max_cpu_percent);
        let (pause_tx, pause_rx) = watch::channel(false);

        Arc::new(Self {
            slab_pool,
            bandwidth,
            cpu,
            hard_ceiling: Mutex::new(ceiling),
            active_limits: Mutex::new(effective),
            paused: AtomicBool::new(false),
            pause_tx,
            pause_rx,
        })
    }

    /// Apply new limits (from live TUI, remote peer, or schedule tick), clamped to local hard ceiling.
    pub fn apply_limits(&self, requested: ResourceLimits) -> ResourceLimits {
        let ceiling = *self.hard_ceiling.lock().unwrap();
        let effective = requested.strictest(ceiling);
        *self.active_limits.lock().unwrap() = effective;

        self.slab_pool.set_max_bytes(effective.max_ram_bytes);
        self.bandwidth.set_rate_bps(effective.max_speed_bps);
        self.cpu.set_max_cpu_percent(effective.max_cpu_percent);
        effective
    }

    pub fn active_limits(&self) -> ResourceLimits {
        *self.active_limits.lock().unwrap()
    }

    /// Compute target parallel transfer lanes dynamically from current live RAM & CPU limits.
    /// Raising RAM or CPU in the live TUI immediately allows more concurrent streams/workers.
    pub fn target_parallel_lanes(&self, base_min: usize) -> usize {
        let lim = self.active_limits();
        let ram_mb = (lim.max_ram_bytes / (1024 * 1024)).max(16);
        let ram_lanes = (ram_mb / 32).clamp(4, 32) as f64;
        let cpu_scale = (lim.max_cpu_percent as f64 / 50.0).clamp(0.5, 2.0);
        let cpu_cores = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(4);
        let max_cap = (cpu_cores * 4).clamp(8, 32);
        let desired = (ram_lanes * cpu_scale).round() as usize;
        desired.clamp(base_min.max(4), max_cap)
    }

    pub fn hard_ceiling(&self) -> ResourceLimits {
        *self.hard_ceiling.lock().unwrap()
    }

    pub fn set_paused(&self, paused: bool) {
        self.paused.store(paused, Ordering::SeqCst);
        let _ = self.pause_tx.send(paused);
    }

    pub fn is_paused(&self) -> bool {
        self.paused.load(Ordering::SeqCst)
    }

    /// Suspends the caller while the governor is paused.
    pub async fn wait_if_paused(&self) {
        if !self.is_paused() {
            return;
        }
        let mut rx = self.pause_rx.clone();
        while *rx.borrow_and_update() {
            if rx.changed().await.is_err() {
                break;
            }
        }
    }
}
