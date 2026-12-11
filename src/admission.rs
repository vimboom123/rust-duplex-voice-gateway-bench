use std::sync::{
    atomic::{AtomicU64, AtomicUsize, Ordering},
    Arc,
};
use std::time::{Duration, Instant};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// Explicit backpressure error returned when bounded concurrency permits remain saturated
/// past the configured admission timeout.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackpressureError {
    pub waited_us: u64,
    pub active_turns: usize,
    pub max_concurrent_turns: usize,
}

impl std::fmt::Display for BackpressureError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "admission backpressure timeout after {}us ({}/{} active turns)",
            self.waited_us, self.active_turns, self.max_concurrent_turns
        )
    }
}

impl std::error::Error for BackpressureError {}

/// Snapshot of admission-controller concurrency and queue telemetry.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AdmissionSnapshot {
    pub max_concurrent_turns: usize,
    pub active_turns: usize,
    pub waiting_turns: usize,
    pub peak_concurrent_turns: usize,
    pub total_acquired: u64,
    pub rejected_backpressure: u64,
    pub total_wait_us: u64,
}

/// Bounded-concurrency admission controller backed by `tokio::sync::Semaphore`.
#[derive(Debug)]
pub struct AdmissionController {
    semaphore: Arc<Semaphore>,
    max_concurrent_turns: usize,
    acquire_timeout: Duration,
    active_turns: AtomicUsize,
    waiting_turns: AtomicUsize,
    peak_concurrent_turns: AtomicUsize,
    total_acquired: AtomicU64,
    rejected_backpressure: AtomicU64,
    total_wait_us: AtomicU64,
}

impl AdmissionController {
    pub fn new(max_concurrent_turns: usize, acquire_timeout: Duration) -> Arc<Self> {
        let cap = max_concurrent_turns.max(1);
        Arc::new(Self {
            semaphore: Arc::new(Semaphore::new(cap)),
            max_concurrent_turns: cap,
            acquire_timeout,
            active_turns: AtomicUsize::new(0),
            waiting_turns: AtomicUsize::new(0),
            peak_concurrent_turns: AtomicUsize::new(0),
            total_acquired: AtomicU64::new(0),
            rejected_backpressure: AtomicU64::new(0),
            total_wait_us: AtomicU64::new(0),
        })
    }

    pub fn max_concurrent_turns(&self) -> usize {
        self.max_concurrent_turns
    }

    /// Acquires a bounded turn permit, measuring exact queue wait latency (`semaphore_wait_us`).
    pub async fn acquire(self: &Arc<Self>) -> Result<(OwnedAdmissionPermit, u64), BackpressureError> {
        let started = Instant::now();
        self.waiting_turns.fetch_add(1, Ordering::AcqRel);
        let _wait_guard = WaitGuard {
            controller: Arc::clone(self),
        };

        let acquired = tokio::time::timeout(
            self.acquire_timeout,
            Arc::clone(&self.semaphore).acquire_owned(),
        )
        .await;

        let waited_us = started.elapsed().as_micros() as u64;
        self.total_wait_us.fetch_add(waited_us, Ordering::Relaxed);

        match acquired {
            Ok(Ok(permit)) => {
                let active = self.active_turns.fetch_add(1, Ordering::AcqRel) + 1;
                self.peak_concurrent_turns
                    .fetch_max(active, Ordering::Relaxed);
                self.total_acquired.fetch_add(1, Ordering::Relaxed);
                Ok((
                    OwnedAdmissionPermit {
                        _permit: permit,
                        controller: Arc::clone(self),
                    },
                    waited_us,
                ))
            }
            Ok(Err(_)) | Err(_) => {
                self.rejected_backpressure.fetch_add(1, Ordering::Relaxed);
                Err(BackpressureError {
                    waited_us,
                    active_turns: self.active_turns.load(Ordering::Acquire),
                    max_concurrent_turns: self.max_concurrent_turns,
                })
            }
        }
    }

    pub fn snapshot(&self) -> AdmissionSnapshot {
        AdmissionSnapshot {
            max_concurrent_turns: self.max_concurrent_turns,
            active_turns: self.active_turns.load(Ordering::Acquire),
            waiting_turns: self.waiting_turns.load(Ordering::Acquire),
            peak_concurrent_turns: self.peak_concurrent_turns.load(Ordering::Acquire),
            total_acquired: self.total_acquired.load(Ordering::Relaxed),
            rejected_backpressure: self.rejected_backpressure.load(Ordering::Relaxed),
            total_wait_us: self.total_wait_us.load(Ordering::Relaxed),
        }
    }
}

struct WaitGuard {
    controller: Arc<AdmissionController>,
}

impl Drop for WaitGuard {
    fn drop(&mut self) {
        self.controller.waiting_turns.fetch_sub(1, Ordering::AcqRel);
    }
}

/// RAII admission permit guaranteeing permit release and counter decrement on drop/abort.
#[derive(Debug)]
pub struct OwnedAdmissionPermit {
    _permit: OwnedSemaphorePermit,
    controller: Arc<AdmissionController>,
}

impl Drop for OwnedAdmissionPermit {
    fn drop(&mut self) {
        self.controller.active_turns.fetch_sub(1, Ordering::AcqRel);
    }
}
