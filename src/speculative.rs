use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, RwLock};
use std::time::Instant;
use tokio::sync::{oneshot, watch};
use tokio::task::JoinHandle;

/// Canonicalizes an ASR utterance so minor whitespace or trailing punctuation edits
/// still hit the speculative pre-search cache.
pub fn normalize_utterance(text: &str) -> String {
    let trimmed = text
        .trim()
        .trim_end_matches(['.', '?', '!', ',', ';', '。', '？', '！', '，', '；']);
    let mut out = String::with_capacity(trimmed.len());
    let mut prev_ws = false;
    for ch in trimmed.chars() {
        if ch.is_whitespace() {
            if !prev_ws {
                out.push(' ');
                prev_ws = true;
            }
        } else {
            out.push(ch.to_ascii_lowercase());
            prev_ws = false;
        }
    }
    out
}

/// Deterministic 64-bit FNV-1a hash for normalized utterance keys.
pub fn utterance_hash(text: &str) -> u64 {
    let normalized = normalize_utterance(text);
    let mut hash: u64 = 0xcbf29ce484222325;
    for byte in normalized.as_bytes() {
        hash ^= *byte as u64;
        hash = hash.wrapping_mul(0x100000001b3);
    }
    hash
}

/// Pre-synthesized speculative response payload stored in cache or produced by pre-warm worker.
#[derive(Debug, Clone)]
pub struct SpeculativePayload {
    pub utterance_hash: u64,
    pub canonical_text: String,
    pub response_text: String,
    pub audio_chunks: Vec<Vec<u8>>,
    pub from_cache: bool,
}

#[derive(Debug, Default)]
struct CacheInner {
    map: HashMap<u64, Arc<SpeculativePayload>>,
    order: VecDeque<u64>,
}

/// Thread-safe bounded FIFO cache for speculative ASR pre-search hits.
/// Memory usage is strictly bounded by `max_entries` so RSS remains flat under sustained load.
#[derive(Debug)]
pub struct SpeculativeCache {
    max_entries: usize,
    inner: RwLock<CacheInner>,
}

impl SpeculativeCache {
    pub fn new(max_entries: usize) -> Arc<Self> {
        Arc::new(Self {
            max_entries: max_entries.max(1),
            inner: RwLock::new(CacheInner::default()),
        })
    }

    pub fn get(&self, hash: u64) -> Option<Arc<SpeculativePayload>> {
        let guard = self.inner.read().expect("speculative cache lock poisoned");
        guard.map.get(&hash).cloned()
    }

    pub fn insert(&self, payload: SpeculativePayload) -> Arc<SpeculativePayload> {
        let entry = Arc::new(payload);
        let hash = entry.utterance_hash;
        let mut guard = self.inner.write().expect("speculative cache lock poisoned");
        if let std::collections::hash_map::Entry::Occupied(mut existing) = guard.map.entry(hash) {
            existing.insert(Arc::clone(&entry));
            return entry;
        }
        while guard.map.len() >= self.max_entries {
            if let Some(evicted) = guard.order.pop_front() {
                guard.map.remove(&evicted);
            } else {
                break;
            }
        }
        guard.order.push_back(hash);
        guard.map.insert(hash, Arc::clone(&entry));
        entry
    }

    pub fn len(&self) -> usize {
        self.inner
            .read()
            .expect("speculative cache lock poisoned")
            .map
            .len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Report returned by `discard_candidate` detailing exact epoch invalidation and cleanup latency.
#[derive(Debug, Clone)]
pub struct DiscardReport {
    pub turn_id: u64,
    pub stale_generation: u64,
    pub reason: String,
    pub cancel_cleanup_us: u64,
}

/// Active epoch-guarded speculative candidate running in the background during an utterance.
#[derive(Debug)]
pub struct SpeculativeCandidate {
    pub turn_id: u64,
    pub generation: u64,
    pub utterance_hash: u64,
    pub cancel_tx: watch::Sender<bool>,
    pub ready: Option<Arc<SpeculativePayload>>,
    pub result_rx: Option<oneshot::Receiver<Arc<SpeculativePayload>>>,
    pub worker: Option<JoinHandle<()>>,
}

impl SpeculativeCandidate {
    /// Checks non-blockingly whether the speculative background task has already completed.
    pub fn poll_ready(&mut self) -> Option<Arc<SpeculativePayload>> {
        if let Some(ref ready) = self.ready {
            return Some(Arc::clone(ready));
        }
        if let Some(rx) = self.result_rx.as_mut() {
            match rx.try_recv() {
                Ok(payload) => {
                    self.ready = Some(Arc::clone(&payload));
                    self.result_rx = None;
                    return Some(payload);
                }
                Err(oneshot::error::TryRecvError::Closed) => {
                    self.result_rx = None;
                }
                Err(oneshot::error::TryRecvError::Empty) => {}
            }
        }
        None
    }

    /// Awaits completion of a matching speculative candidate (or returns immediately if ready).
    /// Takes `&mut self` so callers can cancel via `discard_candidate` inside `tokio::select!`.
    pub async fn await_ready(&mut self) -> Option<Arc<SpeculativePayload>> {
        if let Some(ready) = self.ready.take() {
            if let Some(worker) = self.worker.take() {
                let _ = worker.await;
            }
            return Some(ready);
        }
        let payload = match self.result_rx.take() {
            Some(rx) => rx.await.ok(),
            None => None,
        };
        if let Some(worker) = self.worker.take() {
            let _ = worker.await;
        }
        payload
    }

    /// Race-free cancellation of an active or completed speculative candidate (`discard_candidate`).
    /// Signals the cancellation channel, aborts the worker task, awaits complete task teardown,
    /// and measures exact `cancel_cleanup_us`.
    pub async fn discard_candidate(mut self, reason: impl Into<String>) -> DiscardReport {
        let started = Instant::now();
        let reason = reason.into();
        let _ = self.cancel_tx.send(true);
        self.ready = None;
        self.result_rx = None;
        if let Some(worker) = self.worker.take() {
            worker.abort();
            let _ = worker.await;
        }
        DiscardReport {
            turn_id: self.turn_id,
            stale_generation: self.generation,
            reason,
            cancel_cleanup_us: started.elapsed().as_micros() as u64,
        }
    }
}

impl Drop for SpeculativeCandidate {
    fn drop(&mut self) {
        let _ = self.cancel_tx.send(true);
        if let Some(worker) = self.worker.take() {
            worker.abort();
        }
    }
}
