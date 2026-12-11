use std::sync::atomic::{AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

/// Bounded Rayon CPU pool with dynamic concurrency + duty-cycle throttling.
/// Compression, decompression, and hashing MUST be offloaded here—never run inline on Tokio threads.
pub struct CpuGovernor {
    pool: rayon::ThreadPool,
    total_cores: usize,
    max_cpu_percent: AtomicU8,
    active_slots: Mutex<usize>,
    slot_cv: Condvar,
    target_concurrency: AtomicUsize,
}

impl CpuGovernor {
    pub fn new(max_cpu_percent: u8) -> Arc<Self> {
        let total_cores = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(2)
            .max(1);

        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(total_cores)
            .thread_name(|i| format!("ehcopy-cpu-{}", i))
            .build()
            .expect("failed to build rayon CPU pool");

        let pct = max_cpu_percent.clamp(1, 100);
        let target = Self::concurrency_for(total_cores, pct);

        Arc::new(Self {
            pool,
            total_cores,
            max_cpu_percent: AtomicU8::new(pct),
            active_slots: Mutex::new(0),
            slot_cv: Condvar::new(),
            target_concurrency: AtomicUsize::new(target),
        })
    }

    fn concurrency_for(total_cores: usize, pct: u8) -> usize {
        let scaled = ((total_cores as f64) * (pct as f64) / 100.0).ceil() as usize;
        scaled.clamp(1, total_cores)
    }

    pub fn max_cpu_percent(&self) -> u8 {
        self.max_cpu_percent.load(Ordering::Relaxed)
    }

    pub fn total_cores(&self) -> usize {
        self.total_cores
    }

    /// Live-update the CPU percentage ceiling (1..=100).
    pub fn set_max_cpu_percent(&self, pct: u8) {
        let pct = pct.clamp(1, 100);
        self.max_cpu_percent.store(pct, Ordering::Relaxed);
        let target = Self::concurrency_for(self.total_cores, pct);
        self.target_concurrency.store(target, Ordering::Relaxed);
        self.slot_cv.notify_all();
    }

    /// Run a CPU-intensive closure synchronously on the bounded Rayon pool,
    /// enforcing concurrency slots and duty-cycle pacing when `max_cpu_percent < 100`.
    pub fn run_blocking<F, R>(&self, f: F) -> R
    where
        F: FnOnce() -> R + Send,
        R: Send,
    {
        self.acquire_slot();
        let start = Instant::now();
        let result = self.pool.install(f);
        let work_dur = start.elapsed();
        self.release_slot();

        // Duty-cycle throttle when fractional CPU < 100% and single-core or low cap
        let pct = self.max_cpu_percent.load(Ordering::Relaxed);
        if pct < 95 && work_dur > Duration::from_micros(200) {
            let target_threads = self.target_concurrency.load(Ordering::Relaxed) as f64;
            let desired_cores = (self.total_cores as f64) * (pct as f64 / 100.0);
            if target_threads > desired_cores && desired_cores > 0.0 {
                // Sleep proportionally so average duty cycle matches desired_cores / target_threads
                let ratio = (target_threads / desired_cores) - 1.0;
                let sleep_dur = Duration::from_secs_f64((work_dur.as_secs_f64() * ratio).min(0.05));
                if sleep_dur >= Duration::from_micros(500) {
                    std::thread::sleep(sleep_dur);
                }
            }
        }

        result
    }

    /// Offload CPU-bound work from an async Tokio task onto the bounded Rayon pool.
    pub async fn spawn_async<F, R>(self: &Arc<Self>, f: F) -> R
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        let gov = Arc::clone(self);
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.pool.spawn(move || {
            gov.acquire_slot();
            let start = Instant::now();
            let res = f();
            let work_dur = start.elapsed();
            gov.release_slot();

            let pct = gov.max_cpu_percent.load(Ordering::Relaxed);
            if pct < 95 && work_dur > Duration::from_micros(200) {
                let target_threads = gov.target_concurrency.load(Ordering::Relaxed) as f64;
                let desired_cores = (gov.total_cores as f64) * (pct as f64 / 100.0);
                if target_threads > desired_cores && desired_cores > 0.0 {
                    let ratio = (target_threads / desired_cores) - 1.0;
                    let sleep_dur =
                        Duration::from_secs_f64((work_dur.as_secs_f64() * ratio).min(0.05));
                    if sleep_dur >= Duration::from_micros(500) {
                        std::thread::sleep(sleep_dur);
                    }
                }
            }
            let _ = tx.send(res);
        });
        rx.await.expect("rayon CPU task dropped before completing")
    }

    fn acquire_slot(&self) {
        let mut active = self.active_slots.lock().unwrap();
        while *active >= self.target_concurrency.load(Ordering::Relaxed) {
            active = self.slot_cv.wait(active).unwrap();
        }
        *active += 1;
    }

    fn release_slot(&self) {
        let mut active = self.active_slots.lock().unwrap();
        *active = active.saturating_sub(1);
        self.slot_cv.notify_one();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_cpu_governor_async_offload() {
        let gov = CpuGovernor::new(50);
        let sum = gov.spawn_async(|| (1u64..=1000).sum::<u64>()).await;
        assert_eq!(sum, 500_500);
        gov.set_max_cpu_percent(80);
        assert_eq!(gov.max_cpu_percent(), 80);
    }
}
