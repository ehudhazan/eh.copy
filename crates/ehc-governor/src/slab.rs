use std::ops::{Deref, DerefMut};
use std::sync::{Arc, Mutex};
use tokio::sync::Notify;

struct SlabPoolState {
    slab_size: usize,
    max_slabs: usize,
    in_use: usize,
    free_list: Vec<Vec<u8>>,
}

/// Fixed-size, dynamically resizable RAM Buffer Slab Pool.
/// All large file/chunk buffers are acquired from this pool so memory stays deterministically bounded.
pub struct BufferSlabPool {
    state: Mutex<SlabPoolState>,
    notify: Notify,
}

impl BufferSlabPool {
    pub fn new(slab_size: usize, max_bytes: u64) -> Arc<Self> {
        let slab_size = slab_size.max(4096);
        let max_slabs = ((max_bytes as usize) / slab_size).max(1);
        Arc::new(Self {
            state: Mutex::new(SlabPoolState {
                slab_size,
                max_slabs,
                in_use: 0,
                free_list: Vec::new(),
            }),
            notify: Notify::new(),
        })
    }

    pub fn slab_size(&self) -> usize {
        self.state.lock().unwrap().slab_size
    }

    pub fn max_bytes(&self) -> u64 {
        let st = self.state.lock().unwrap();
        (st.max_slabs * st.slab_size) as u64
    }

    pub fn in_use_bytes(&self) -> u64 {
        let st = self.state.lock().unwrap();
        (st.in_use * st.slab_size) as u64
    }

    pub fn allocated_bytes(&self) -> u64 {
        let st = self.state.lock().unwrap();
        ((st.in_use + st.free_list.len()) * st.slab_size) as u64
    }

    /// Dynamically resize the pool's RAM cap.
    /// If shrunk, excess cached buffers are freed immediately and future acquisitions wait until `in_use < max_slabs`.
    pub fn set_max_bytes(&self, new_max_bytes: u64) {
        let mut st = self.state.lock().unwrap();
        let new_max_slabs = ((new_max_bytes as usize) / st.slab_size).max(1);
        let grew = new_max_slabs > st.max_slabs;
        st.max_slabs = new_max_slabs;

        // Drop excess free buffers immediately when shrinking
        let allowed_free = st.max_slabs.saturating_sub(st.in_use);
        if st.free_list.len() > allowed_free {
            st.free_list.truncate(allowed_free);
            st.free_list.shrink_to_fit();
        }
        drop(st);

        if grew {
            self.notify.notify_waiters();
        }
    }

    /// Try to acquire a buffer slab without blocking.
    pub fn try_acquire(self: &Arc<Self>) -> Option<SlabGuard> {
        let mut st = self.state.lock().unwrap();
        if st.in_use < st.max_slabs {
            st.in_use += 1;
            let buf = st
                .free_list
                .pop()
                .unwrap_or_else(|| vec![0u8; st.slab_size]);
            Some(SlabGuard {
                pool: Arc::clone(self),
                buf: Some(buf),
            })
        } else {
            None
        }
    }

    /// Acquire a buffer slab asynchronously, waiting if the pool is at capacity.
    pub async fn acquire(self: &Arc<Self>) -> SlabGuard {
        loop {
            let notified = self.notify.notified();
            if let Some(guard) = self.try_acquire() {
                return guard;
            }
            notified.await;
        }
    }

    fn release(&self, mut buf: Vec<u8>) {
        let mut st = self.state.lock().unwrap();
        st.in_use = st.in_use.saturating_sub(1);
        let allowed_free = st.max_slabs.saturating_sub(st.in_use);
        if st.free_list.len() < allowed_free && buf.len() == st.slab_size {
            buf.resize(st.slab_size, 0);
            st.free_list.push(buf);
        }
        drop(st);
        self.notify.notify_one();
    }
}

/// RAII handle to a slab buffer; automatically returns the buffer to the pool on drop.
pub struct SlabGuard {
    pool: Arc<BufferSlabPool>,
    buf: Option<Vec<u8>>,
}

impl Deref for SlabGuard {
    type Target = [u8];

    fn deref(&self) -> &Self::Target {
        self.buf.as_deref().unwrap_or(&[])
    }
}

impl DerefMut for SlabGuard {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.buf.as_deref_mut().unwrap_or(&mut [])
    }
}

impl Drop for SlabGuard {
    fn drop(&mut self) {
        if let Some(buf) = self.buf.take() {
            self.pool.release(buf);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_slab_pool_bounds_and_dynamic_resize() {
        let pool = BufferSlabPool::new(64 * 1024, 128 * 1024); // 2 slabs max
        let g1 = pool.try_acquire().expect("slab 1");
        let g2 = pool.try_acquire().expect("slab 2");
        assert!(pool.try_acquire().is_none(), "pool must enforce max_slabs");
        assert_eq!(pool.in_use_bytes(), 128 * 1024);

        // Shrink to 1 slab while 2 are in use
        pool.set_max_bytes(64 * 1024);
        drop(g1);
        // Still 1 in use == max_slabs (1), so try_acquire returns None
        assert!(pool.try_acquire().is_none());
        drop(g2);
        // Now 0 in use, 1 free slab cached
        assert_eq!(pool.in_use_bytes(), 0);
        assert_eq!(pool.allocated_bytes(), 64 * 1024);

        // Grow to 3 slabs
        pool.set_max_bytes(192 * 1024);
        let _a = pool.acquire().await;
        let _b = pool.acquire().await;
        let _c = pool.acquire().await;
        assert!(pool.try_acquire().is_none());
    }
}
