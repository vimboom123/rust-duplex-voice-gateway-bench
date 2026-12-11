use crate::speculative::{normalize_utterance, utterance_hash, SpeculativePayload};
use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

/// Upstream synthesis latency and streaming configuration.
#[derive(Debug, Clone)]
pub struct PipelineConfig {
    /// Minimum speculative background pre-warm duration (ms).
    pub spec_prewarm_min_ms: u64,
    /// Maximum speculative background pre-warm duration (ms).
    pub spec_prewarm_max_ms: u64,
    /// Speculative hit commit overhead (microseconds, e.g., cache lookup + TTS frame kick).
    pub spec_commit_min_us: u64,
    pub spec_commit_max_us: u64,
    /// Cold turn upstream LLM TTFT + TTS first-audio latency range (ms).
    pub cold_ttfa_min_ms: u64,
    pub cold_ttfa_max_ms: u64,
    /// Number of synthesized PCM chunks emitted per turn.
    pub audio_chunks_per_turn: usize,
    /// Size of each synthesized PCM egress chunk (bytes, 1920B = 60ms @ 16kHz 16-bit mono).
    pub audio_chunk_bytes: usize,
    /// Inter-chunk pacing delay during TTS audio streaming (ms).
    pub chunk_pacing_ms: u64,
}

impl Default for PipelineConfig {
    fn default() -> Self {
        Self {
            spec_prewarm_min_ms: 8,
            spec_prewarm_max_ms: 20,
            spec_commit_min_us: 800,
            spec_commit_max_us: 3_500,
            cold_ttfa_min_ms: 35,
            cold_ttfa_max_ms: 95,
            audio_chunks_per_turn: 5,
            audio_chunk_bytes: 1920,
            chunk_pacing_ms: 6,
        }
    }
}

impl PipelineConfig {
    /// Fast deterministic configuration for unit and concurrency race tests.
    pub fn fast_for_tests() -> Self {
        Self {
            spec_prewarm_min_ms: 4,
            spec_prewarm_max_ms: 10,
            spec_commit_min_us: 100,
            spec_commit_max_us: 400,
            cold_ttfa_min_ms: 25,
            cold_ttfa_max_ms: 45,
            audio_chunks_per_turn: 4,
            audio_chunk_bytes: 640,
            chunk_pacing_ms: 4,
        }
    }

    /// Slow streaming profile useful for deterministic mid-playback barge-in tests.
    pub fn slow_streaming_for_barge_in_test() -> Self {
        Self {
            spec_prewarm_min_ms: 40,
            spec_prewarm_max_ms: 60,
            spec_commit_min_us: 200,
            spec_commit_max_us: 500,
            cold_ttfa_min_ms: 20,
            cold_ttfa_max_ms: 30,
            audio_chunks_per_turn: 20,
            audio_chunk_bytes: 640,
            chunk_pacing_ms: 25,
        }
    }
}

/// Pluggable upstream ASR/LLM/TTS synthesis backend.
pub trait UpstreamPipeline: Send + Sync + 'static {
    fn prewarm_speculative(
        &self,
        turn_id: u64,
        generation: u64,
        text: String,
    ) -> Pin<Box<dyn Future<Output = SpeculativePayload> + Send + '_>>;

    fn synthesize_cold(
        &self,
        turn_id: u64,
        generation: u64,
        text: String,
    ) -> Pin<Box<dyn Future<Output = SpeculativePayload> + Send + '_>>;

    fn speculative_commit_delay(&self, turn_id: u64, generation: u64) -> Duration;

    fn chunk_pacing_delay(&self) -> Duration;
}

/// Deterministic, lock-free jittered upstream pipeline simulator for reproducible benchmarks.
#[derive(Debug, Clone)]
pub struct SimulatedPipeline {
    cfg: PipelineConfig,
}

impl SimulatedPipeline {
    pub fn new(cfg: PipelineConfig) -> Self {
        Self { cfg }
    }

    fn jitter_range(seed_a: u64, seed_b: u64, salt: u64, min: u64, max: u64) -> u64 {
        if max <= min {
            return min;
        }
        let mut x = seed_a
            .wrapping_mul(0x9E3779B97F4A7C15)
            ^ seed_b.wrapping_mul(0xBF58476D1CE4E5B9)
            ^ salt.wrapping_mul(0x94D049BB133111EB);
        x ^= x >> 30;
        x = x.wrapping_mul(0xbf58476d1ce4e5b9);
        x ^= x >> 27;
        x = x.wrapping_mul(0x94d049bb133111eb);
        x ^= x >> 31;
        min + (x % (max - min + 1))
    }

    fn build_payload(&self, text: &str, hash: u64, from_cache: bool) -> SpeculativePayload {
        let canonical = normalize_utterance(text);
        let response_text = format!("ack:{canonical}");
        let mut audio_chunks = Vec::with_capacity(self.cfg.audio_chunks_per_turn);
        for chunk_idx in 0..self.cfg.audio_chunks_per_turn {
            let mut pcm = vec![0u8; self.cfg.audio_chunk_bytes];
            // Deterministic synthetic 16-bit PCM tone pattern tagged by hash & chunk index.
            let amp: i16 = 1800 + ((hash as i16).abs() % 600);
            for (i, sample) in pcm.as_chunks_mut::<2>().0.iter_mut().enumerate() {
                let phase = ((i + chunk_idx * 17) % 32) as i16 - 16;
                let val = (amp / 16).saturating_mul(phase);
                let bytes = val.to_le_bytes();
                sample[0] = bytes[0];
                sample[1] = bytes[1];
            }
            audio_chunks.push(pcm);
        }
        SpeculativePayload {
            utterance_hash: hash,
            canonical_text: canonical,
            response_text,
            audio_chunks,
            from_cache,
        }
    }
}

impl UpstreamPipeline for SimulatedPipeline {
    fn prewarm_speculative(
        &self,
        turn_id: u64,
        generation: u64,
        text: String,
    ) -> Pin<Box<dyn Future<Output = SpeculativePayload> + Send + '_>> {
        Box::pin(async move {
            let hash = utterance_hash(&text);
            let delay_ms = Self::jitter_range(
                turn_id,
                generation ^ hash,
                0xA11CE,
                self.cfg.spec_prewarm_min_ms,
                self.cfg.spec_prewarm_max_ms,
            );
            if delay_ms > 0 {
                tokio::time::sleep(Duration::from_millis(delay_ms)).await;
            }
            self.build_payload(&text, hash, false)
        })
    }

    fn synthesize_cold(
        &self,
        turn_id: u64,
        generation: u64,
        text: String,
    ) -> Pin<Box<dyn Future<Output = SpeculativePayload> + Send + '_>> {
        Box::pin(async move {
            let hash = utterance_hash(&text);
            let delay_ms = Self::jitter_range(
                turn_id,
                generation ^ hash,
                0xC01D,
                self.cfg.cold_ttfa_min_ms,
                self.cfg.cold_ttfa_max_ms,
            );
            if delay_ms > 0 {
                tokio::time::sleep(Duration::from_millis(delay_ms)).await;
            }
            self.build_payload(&text, hash, false)
        })
    }

    fn speculative_commit_delay(&self, turn_id: u64, generation: u64) -> Duration {
        let us = Self::jitter_range(
            turn_id,
            generation,
            0x59EC,
            self.cfg.spec_commit_min_us,
            self.cfg.spec_commit_max_us,
        );
        Duration::from_micros(us)
    }

    fn chunk_pacing_delay(&self) -> Duration {
        Duration::from_millis(self.cfg.chunk_pacing_ms)
    }
}
