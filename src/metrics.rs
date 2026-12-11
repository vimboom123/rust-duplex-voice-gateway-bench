use serde::{Deserialize, Serialize};
use std::sync::{
    atomic::{AtomicU64, AtomicUsize, Ordering},
    Arc,
};

/// Shared lock-free gateway telemetry counters.
#[derive(Debug, Default)]
pub struct GatewayMetrics {
    pub active_sessions: AtomicUsize,
    pub total_sessions: AtomicU64,
    pub active_background_tasks: AtomicUsize,
    pub peak_background_tasks: AtomicUsize,
    pub total_turns_started: AtomicU64,
    pub total_turns_completed: AtomicU64,
    pub total_speculative_hits: AtomicU64,
    pub total_cold_turns: AtomicU64,
    pub total_cache_reuses: AtomicU64,
    pub total_discard_candidates: AtomicU64,
    pub total_barge_ins: AtomicU64,
    pub stale_egress_frames_dropped: AtomicU64,
    pub total_ingress_frames: AtomicU64,
    pub total_egress_frames: AtomicU64,
    pub total_ingress_bytes: AtomicU64,
    pub total_egress_bytes: AtomicU64,
}

impl GatewayMetrics {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub fn track_task(self: &Arc<Self>) -> TaskGuard {
        let now = self.active_background_tasks.fetch_add(1, Ordering::AcqRel) + 1;
        self.peak_background_tasks.fetch_max(now, Ordering::Relaxed);
        TaskGuard {
            metrics: Arc::clone(self),
        }
    }

    pub fn active_tasks(&self) -> usize {
        self.active_background_tasks.load(Ordering::Acquire)
    }
}

/// RAII task counter guard ensuring leaked/orphaned background tasks are impossible to hide.
#[derive(Debug)]
pub struct TaskGuard {
    metrics: Arc<GatewayMetrics>,
}

impl Drop for TaskGuard {
    fn drop(&mut self) {
        self.metrics
            .active_background_tasks
            .fetch_sub(1, Ordering::AcqRel);
    }
}

/// Exact percentile summary calculated from microsecond samples.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct LatencySummary {
    pub count: usize,
    pub min_us: u64,
    pub p50_us: u64,
    pub p95_us: u64,
    pub p99_us: u64,
    pub p999_us: u64,
    pub max_us: u64,
    pub mean_us: f64,
}

impl LatencySummary {
    pub fn from_samples(samples: &[u64]) -> Self {
        if samples.is_empty() {
            return Self::default();
        }
        let mut sorted = samples.to_vec();
        sorted.sort_unstable();
        let count = sorted.len();
        let sum: u128 = sorted.iter().map(|&v| v as u128).sum();
        let pct = |p: f64| -> u64 {
            let idx = ((p / 100.0) * ((count - 1) as f64)).round() as usize;
            sorted[idx.min(count - 1)]
        };
        Self {
            count,
            min_us: sorted[0],
            p50_us: pct(50.0),
            p95_us: pct(95.0),
            p99_us: pct(99.0),
            p999_us: pct(99.9),
            max_us: sorted[count - 1],
            mean_us: sum as f64 / count as f64,
        }
    }
}

/// Reads Linux `/proc/<pid|self>/status` and returns `(VmRSS_KiB, VmHWM_KiB)`.
pub fn read_process_rss_kb(pid: Option<u32>) -> Option<(u64, u64)> {
    let path = match pid {
        Some(p) => format!("/proc/{p}/status"),
        None => "/proc/self/status".to_string(),
    };
    let text = std::fs::read_to_string(path).ok()?;
    let mut rss = None;
    let mut hwm = None;
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix("VmRSS:") {
            rss = rest.split_whitespace().next()?.parse::<u64>().ok();
        } else if let Some(rest) = line.strip_prefix("VmHWM:") {
            hwm = rest.split_whitespace().next()?.parse::<u64>().ok();
        }
    }
    rss.map(|r| (r, hwm.unwrap_or(r)))
}
