use serde::{Deserialize, Serialize};

/// Binary ingress header size: 8-byte turn_id (BE) + 4-byte seq (BE).
pub const PCM_INGRESS_HEADER_BYTES: usize = 12;
/// Binary egress header size: 8-byte turn_id (BE) + 8-byte generation (BE) + 4-byte seq (BE).
pub const PCM_EGRESS_HEADER_BYTES: usize = 20;
/// Maximum PCM ingress chunk payload size (bytes).
pub const MAX_PCM_CHUNK_BYTES: usize = 16_384;
/// Maximum total PCM ingress accepted for a single turn (30s @ 16kHz 16-bit mono).
pub const MAX_TURN_PCM_BYTES: usize = 30 * 32_000;
/// Default RMS voice-activity threshold for 16-bit signed PCM.
pub const DEFAULT_VAD_RMS_THRESHOLD: u32 = 220;

/// Client-to-gateway JSON control messages.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ClientControl {
    TurnStart {
        turn_id: u64,
        #[serde(default)]
        client_ts_us: u64,
        #[serde(default)]
        hint: Option<String>,
    },
    AsrPartial {
        turn_id: u64,
        revision: u32,
        text: String,
        #[serde(default)]
        stable: bool,
        #[serde(default)]
        confidence: f32,
    },
    TurnEnd {
        turn_id: u64,
        #[serde(default)]
        final_text: Option<String>,
        #[serde(default)]
        client_ts_us: u64,
    },
    BargeIn {
        turn_id: u64,
        #[serde(default)]
        reason: String,
        #[serde(default)]
        client_ts_us: u64,
    },
    Ping {
        seq: u64,
        client_ts_us: u64,
    },
    StatsRequest,
}

/// Split-stage per-turn latency metrics emitted on completion.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct TurnStageMetrics {
    pub ws_ingress_us: u64,
    pub semaphore_wait_us: u64,
    pub cancel_cleanup_us: u64,
    pub ttfa_us: u64,
    pub total_turn_us: u64,
    pub speculative_hit: bool,
    pub cache_reused: bool,
    pub barge_in_revisions: u32,
    pub pcm_ingress_bytes: usize,
    pub voiced_frames: u32,
}

/// Snapshot of gateway runtime counters returned on `StatsRequest`.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct GatewaySnapshotPayload {
    pub active_sessions: usize,
    pub active_turns: usize,
    pub waiting_turns: usize,
    pub peak_concurrent_turns: usize,
    pub active_background_tasks: usize,
    pub total_turns_started: u64,
    pub total_turns_completed: u64,
    pub total_speculative_hits: u64,
    pub total_cold_turns: u64,
    pub total_cache_reuses: u64,
    pub total_discard_candidates: u64,
    pub total_barge_ins: u64,
    pub stale_egress_frames_dropped: u64,
    pub backpressure_rejections: u64,
    pub total_ingress_frames: u64,
    pub total_egress_frames: u64,
    pub cache_entries: usize,
    pub rss_kb: Option<u64>,
    pub hwm_kb: Option<u64>,
}

/// Gateway-to-client JSON control and telemetry events.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ServerEvent {
    TurnAccepted {
        turn_id: u64,
        generation: u64,
        ws_ingress_us: u64,
        semaphore_wait_us: u64,
    },
    SpeculativePrepared {
        turn_id: u64,
        generation: u64,
        utterance_hash: u64,
        cache_hit: bool,
        prepare_us: u64,
    },
    DiscardCandidate {
        turn_id: u64,
        generation: u64,
        stale_generation: u64,
        reason: String,
        cancel_cleanup_us: u64,
    },
    AudioCommit {
        turn_id: u64,
        generation: u64,
        speculative_hit: bool,
        cache_reused: bool,
        ttfa_us: u64,
    },
    TurnComplete {
        turn_id: u64,
        generation: u64,
        audio_bytes: usize,
        audio_chunks: u32,
        stage_metrics: TurnStageMetrics,
    },
    TurnCancelled {
        turn_id: u64,
        generation: u64,
        stale_generation: u64,
        reason: String,
        cancel_cleanup_us: u64,
    },
    BackpressureRejected {
        turn_id: u64,
        queue_wait_us: u64,
        active_turns: usize,
        max_concurrent_turns: usize,
    },
    Pong {
        seq: u64,
        client_ts_us: u64,
    },
    GatewaySnapshot(GatewaySnapshotPayload),
    Error {
        turn_id: Option<u64>,
        code: String,
        detail: String,
    },
}

/// Decoded binary PCM ingress frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PcmIngressFrame<'a> {
    pub turn_id: u64,
    pub seq: u32,
    pub pcm: &'a [u8],
}

/// Decoded binary PCM egress frame carrying monotonic `generation` epoch token.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PcmEgressFrame<'a> {
    pub turn_id: u64,
    pub generation: u64,
    pub seq: u32,
    pub pcm: &'a [u8],
}

pub fn encode_pcm_ingress(turn_id: u64, seq: u32, pcm: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(PCM_INGRESS_HEADER_BYTES + pcm.len());
    out.extend_from_slice(&turn_id.to_be_bytes());
    out.extend_from_slice(&seq.to_be_bytes());
    out.extend_from_slice(pcm);
    out
}

pub fn decode_pcm_ingress(buf: &[u8]) -> Result<PcmIngressFrame<'_>, &'static str> {
    if buf.len() < PCM_INGRESS_HEADER_BYTES {
        return Err("pcm_frame_too_short");
    }
    let pcm = &buf[PCM_INGRESS_HEADER_BYTES..];
    if pcm.is_empty() || pcm.len() > MAX_PCM_CHUNK_BYTES || !pcm.len().is_multiple_of(2) {
        return Err("invalid_pcm_payload");
    }
    let turn_id = u64::from_be_bytes(buf[0..8].try_into().unwrap());
    let seq = u32::from_be_bytes(buf[8..12].try_into().unwrap());
    Ok(PcmIngressFrame { turn_id, seq, pcm })
}

pub fn encode_pcm_egress(turn_id: u64, generation: u64, seq: u32, pcm: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(PCM_EGRESS_HEADER_BYTES + pcm.len());
    out.extend_from_slice(&turn_id.to_be_bytes());
    out.extend_from_slice(&generation.to_be_bytes());
    out.extend_from_slice(&seq.to_be_bytes());
    out.extend_from_slice(pcm);
    out
}

pub fn decode_pcm_egress(buf: &[u8]) -> Result<PcmEgressFrame<'_>, &'static str> {
    if buf.len() < PCM_EGRESS_HEADER_BYTES {
        return Err("egress_frame_too_short");
    }
    let pcm = &buf[PCM_EGRESS_HEADER_BYTES..];
    if !pcm.len().is_multiple_of(2) {
        return Err("egress_pcm_unaligned");
    }
    let turn_id = u64::from_be_bytes(buf[0..8].try_into().unwrap());
    let generation = u64::from_be_bytes(buf[8..16].try_into().unwrap());
    let seq = u32::from_be_bytes(buf[16..20].try_into().unwrap());
    Ok(PcmEgressFrame {
        turn_id,
        generation,
        seq,
        pcm,
    })
}

/// Computes integer RMS energy for 16-bit little-endian PCM audio.
pub fn compute_pcm_rms(pcm: &[u8]) -> u32 {
    let sample_count = pcm.len() / 2;
    if sample_count == 0 {
        return 0;
    }
    let sum_sq: u128 = pcm
        .as_chunks::<2>()
        .0
        .iter()
        .map(|b| {
            let s = i16::from_le_bytes([b[0], b[1]]) as i64;
            (s * s) as u128
        })
        .sum();
    ((sum_sq / sample_count as u128) as f64).sqrt() as u32
}

/// Lightweight streaming energy VAD tracker per turn.
#[derive(Debug, Default)]
pub struct VadState {
    pub total_bytes: usize,
    pub voiced_frames: u32,
    pub quiet_frames: u32,
}

impl VadState {
    pub fn ingest(&mut self, pcm: &[u8]) -> Result<bool, &'static str> {
        if self.total_bytes + pcm.len() > MAX_TURN_PCM_BYTES {
            return Err("pcm_ingress_limit_exceeded");
        }
        self.total_bytes += pcm.len();
        let rms = compute_pcm_rms(pcm);
        if rms >= DEFAULT_VAD_RMS_THRESHOLD {
            self.voiced_frames = self.voiced_frames.saturating_add(1);
            self.quiet_frames = 0;
            Ok(true)
        } else {
            self.quiet_frames = self.quiet_frames.saturating_add(1);
            Ok(false)
        }
    }
}
