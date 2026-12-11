use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::Notify;

struct BucketState {
    rate_bps: Option<u64>,
    tokens: f64,
    burst: f64,
    last_refill: Instant,
}

/// Async Token-Bucket bandwidth limiter with instant live rate updates.
pub struct TokenBucket {
    state: Mutex<BucketState>,
    notify: Notify,
}

impl TokenBucket {
    pub fn new(rate_bps: Option<u64>) -> Arc<Self> {
        let burst = Self::burst_for(rate_bps);
        Arc::new(Self {
            state: Mutex::new(BucketState {
                rate_bps,
                tokens: burst,
                burst,
                last_refill: Instant::now(),
            }),
            notify: Notify::new(),
        })
    }

    fn burst_for(rate_bps: Option<u64>) -> f64 {
        match rate_bps {
            // Allow ~250ms burst (min 64 KiB) so chunks flow smoothly without artificial stalls
            Some(bps) => ((bps as f64) * 0.25).max(65_536.0),
            None => f64::INFINITY,
        }
    }

    pub fn rate_bps(&self) -> Option<u64> {
        self.state.lock().unwrap().rate_bps
    }

    /// Live-update the bandwidth cap (`None` = unlimited). Immediately wakes waiting tasks.
    pub fn set_rate_bps(&self, new_rate: Option<u64>) {
        let mut st = self.state.lock().unwrap();
        let now = Instant::now();
        Self::refill_locked(&mut st, now);
        st.rate_bps = new_rate;
        st.burst = Self::burst_for(new_rate);
        if st.tokens > st.burst {
            st.tokens = st.burst;
        }
        drop(st);
        self.notify.notify_waiters();
    }

    fn refill_locked(st: &mut BucketState, now: Instant) {
        if let Some(rate) = st.rate_bps {
            let elapsed = now.saturating_duration_since(st.last_refill).as_secs_f64();
            if elapsed > 0.0 {
                st.tokens = (st.tokens + elapsed * rate as f64).min(st.burst);
                st.last_refill = now;
            }
        } else {
            st.last_refill = now;
            st.tokens = f64::INFINITY;
        }
    }

    /// Consume `bytes` from the token bucket, sleeping asynchronously if needed.
    /// Splits large requests into chunks <= burst so a single large chunk never deadlocks.
    pub async fn acquire(&self, mut bytes: u64) {
        if bytes == 0 {
            return;
        }

        while bytes > 0 {
            let sleep_dur = {
                let mut st = self.state.lock().unwrap();
                let Some(rate) = st.rate_bps else {
                    return;
                };
                if rate == 0 {
                    return;
                }
                let now = Instant::now();
                Self::refill_locked(&mut st, now);

                let take = (bytes as f64).min(st.burst);
                if st.tokens >= take {
                    st.tokens -= take;
                    bytes = bytes.saturating_sub(take as u64);
                    None
                } else {
                    let deficit = take - st.tokens;
                    let secs = (deficit / rate as f64).clamp(0.001, 0.25);
                    Some(Duration::from_secs_f64(secs))
                }
            };

            if let Some(dur) = sleep_dur {
                let notified = self.notify.notified();
                tokio::select! {
                    _ = tokio::time::sleep(dur) => {}
                    _ = notified => {}
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_token_bucket_paces_and_live_updates() {
        // 1 MiB/s -> burst = 256 KiB; acquiring 512 KiB should take ~250ms
        let tb = TokenBucket::new(Some(1024 * 1024));
        let start = Instant::now();
        tb.acquire(512 * 1024).await;
        let elapsed = start.elapsed();
        assert!(
            elapsed >= Duration::from_millis(150),
            "expected pacing >= 150ms, got {:?}",
            elapsed
        );

        // Switch to unlimited -> immediate return
        tb.set_rate_bps(None);
        let t2 = Instant::now();
        tb.acquire(50 * 1024 * 1024).await;
        assert!(t2.elapsed() < Duration::from_millis(50));
    }
}
