use duplex_voice_gateway::metrics::{read_process_rss_kb, LatencySummary};
use duplex_voice_gateway::protocol::{
    decode_pcm_egress, encode_pcm_ingress, ClientControl, GatewaySnapshotPayload, ServerEvent,
};
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::net::TcpStream;
use tokio_tungstenite::client_async;
use tokio_tungstenite::tungstenite::Message;

#[derive(Debug, Clone)]
struct BenchArgs {
    clients: usize,
    duration_secs: u64,
    max_concurrency: usize,
    acquire_timeout_ms: u64,
    barge_in_ratio: f64,
    spec_prewarm_min_ms: u64,
    spec_prewarm_max_ms: u64,
    cold_ttfa_min_ms: u64,
    cold_ttfa_max_ms: u64,
    chunk_pacing_ms: u64,
    target_url: Option<String>,
    gateway_bin: Option<PathBuf>,
    out_json: PathBuf,
    out_svg: PathBuf,
    render_svg_from: Option<PathBuf>,
}

impl BenchArgs {
    fn parse() -> Self {
        let raw: Vec<String> = std::env::args().collect();
        let smoke = raw.iter().any(|a| a == "--smoke");

        let get = |flag: &str| -> Option<String> {
            raw.windows(2).find(|w| w[0] == flag).map(|w| w[1].clone())
        };
        let get_parsed = |flag: &str, default: u64| -> u64 {
            get(flag)
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(default)
        };
        let get_f64 = |flag: &str, default: f64| -> f64 {
            get(flag)
                .and_then(|v| v.parse::<f64>().ok())
                .unwrap_or(default)
        };

        let clients = get_parsed("--clients", if smoke { 16 } else { 128 }) as usize;
        let duration_secs = get_parsed("--duration-secs", if smoke { 5 } else { 65 });
        let max_concurrency = get_parsed(
            "--max-concurrency",
            if smoke { 12 } else { 96 },
        ) as usize;

        Self {
            clients,
            duration_secs,
            max_concurrency,
            acquire_timeout_ms: get_parsed("--acquire-timeout-ms", 1000),
            barge_in_ratio: get_f64("--barge-in-ratio", 0.30),
            spec_prewarm_min_ms: get_parsed("--spec-prewarm-min-ms", 8),
            spec_prewarm_max_ms: get_parsed("--spec-prewarm-max-ms", 18),
            cold_ttfa_min_ms: get_parsed("--cold-ttfa-min-ms", 35),
            cold_ttfa_max_ms: get_parsed("--cold-ttfa-max-ms", 95),
            chunk_pacing_ms: get_parsed("--chunk-pacing-ms", 5),
            target_url: get("--target"),
            gateway_bin: get("--gateway-bin").map(PathBuf::from),
            out_json: PathBuf::from(
                get("--out-json").unwrap_or_else(|| "BENCHMARK_RESULTS.json".to_string()),
            ),
            out_svg: PathBuf::from(
                get("--out-svg").unwrap_or_else(|| "docs/benchmark_summary.svg".to_string()),
            ),
            render_svg_from: get("--render-svg-from").map(PathBuf::from),
        }
    }
}

#[derive(Debug, Default)]
struct ClientStats {
    turns_attempted: u64,
    turns_completed: u64,
    turns_cancelled_barge_in: u64,
    asr_revisions_discarded: u64,
    speculative_hits: u64,
    cache_reuses: u64,
    cold_turns: u64,
    backpressure_rejections: u64,
    stale_overwrites_detected: u64,
    frames_sent: u64,
    frames_received: u64,
    audio_bytes_received: u64,
    ws_ingress_us: Vec<u64>,
    semaphore_wait_us: Vec<u64>,
    cancel_cleanup_us: Vec<u64>,
    barge_in_e2e_us: Vec<u64>,
    speculative_hit_us: Vec<u64>,
    cold_turn_us: Vec<u64>,
    revised_turn_ttfa_us: Vec<u64>,
    total_turn_us: Vec<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct RssSample {
    elapsed_sec: f64,
    rss_mb: f64,
    hwm_mb: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct BenchmarkReport {
    schema_version: String,
    benchmark_kind: String,
    timestamp_unix_secs: u64,
    environment: EnvironmentInfo,
    config: BenchConfigSummary,
    totals: TotalsSummary,
    latencies: LatencyBreakdown,
    memory: MemorySummary,
    gateway_post_run_snapshot: Option<GatewaySnapshotPayload>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct EnvironmentInfo {
    os: String,
    arch: String,
    logical_cpus: usize,
    cpu_model: String,
    build_profile: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct BenchConfigSummary {
    concurrent_clients: usize,
    target_duration_secs: u64,
    actual_duration_secs: f64,
    max_concurrent_turns: usize,
    acquire_timeout_ms: u64,
    target_barge_in_ratio: f64,
    spec_prewarm_ms: [u64; 2],
    cold_ttfa_ms: [u64; 2],
    chunk_pacing_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct TotalsSummary {
    turns_attempted: u64,
    turns_completed: u64,
    turns_cancelled_barge_in: u64,
    asr_revisions_discarded: u64,
    total_barge_in_and_revision_events: u64,
    effective_barge_in_ratio: f64,
    speculative_hits: u64,
    cache_reuses: u64,
    cold_turns: u64,
    backpressure_rejections: u64,
    stale_overwrites_client_detected: u64,
    stale_egress_frames_dropped_server: u64,
    frames_sent: u64,
    frames_received: u64,
    total_frames: u64,
    audio_mb_received: f64,
    turns_per_sec: f64,
    completed_turns_per_sec: f64,
    frames_per_sec: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct LatencyBreakdown {
    ws_ingress_us: LatencySummary,
    semaphore_wait_us: LatencySummary,
    cancel_cleanup_us: LatencySummary,
    barge_in_e2e_us: LatencySummary,
    speculative_hit_us: LatencySummary,
    cold_turn_us: LatencySummary,
    revised_turn_ttfa_us: LatencySummary,
    total_turn_us: LatencySummary,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct MemorySummary {
    measured_target: String,
    start_rss_mb: f64,
    steady_state_start_rss_mb: f64,
    peak_rss_mb: f64,
    end_rss_mb: f64,
    post_disconnect_rss_mb: f64,
    rss_delta_start_to_end_mb: f64,
    steady_state_drift_mb: f64,
    samples: Vec<RssSample>,
}

struct XorShift64(u64);

impl XorShift64 {
    fn new(seed: u64) -> Self {
        Self(seed.max(1))
    }

    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }

    fn next_f64(&mut self) -> f64 {
        (self.next_u64() >> 11) as f64 / ((1u64 << 53) as f64)
    }
}

fn synthetic_voiced_pcm(seed: u64) -> Vec<u8> {
    let mut pcm = vec![0u8; 640]; // 20ms @ 16kHz 16-bit mono
    for (i, sample) in pcm.as_chunks_mut::<2>().0.iter_mut().enumerate() {
        let wave = (((i as u64 + seed) % 16) as i16 - 8) * 320;
        let b = wave.to_le_bytes();
        sample[0] = b[0];
        sample[1] = b[1];
    }
    pcm
}

fn hot_utterance(idx: u64) -> String {
    let topics = [
        "check telemetry latency budget",
        "summarize active queue depth",
        "status of edge voice node",
        "verify acoustic endpoint threshold",
        "report rolling p99 metrics",
        "inspect semaphore utilization",
        "list active audio streams",
        "confirm failover health probe",
    ];
    let slot = idx % 256;
    format!("{} slot {}", topics[(slot as usize) % topics.len()], slot)
}

fn read_cpu_model() -> String {
    if let Ok(cpuinfo) = std::fs::read_to_string("/proc/cpuinfo") {
        for line in cpuinfo.lines() {
            if let Some(rest) = line.strip_prefix("model name") {
                if let Some((_, val)) = rest.split_once(':') {
                    return val.trim().to_string();
                }
            }
        }
    }
    "unknown".to_string()
}

fn find_gateway_binary(explicit: Option<&Path>) -> PathBuf {
    if let Some(p) = explicit {
        return p.to_path_buf();
    }
    if let Ok(exe) = std::env::current_exe() {
        if let Some(dir) = exe.parent() {
            let candidate = dir.join("voice-gateway");
            if candidate.exists() {
                return candidate;
            }
            let candidate_exe = dir.join("voice-gateway.exe");
            if candidate_exe.exists() {
                return candidate_exe;
            }
        }
    }
    PathBuf::from("voice-gateway")
}

fn spawn_gateway(args: &BenchArgs) -> Result<(Child, String, u32), Box<dyn std::error::Error>> {
    let bin = find_gateway_binary(args.gateway_bin.as_deref());
    let mut child = Command::new(&bin)
        .arg("--bind")
        .arg("127.0.0.1:0")
        .arg("--max-concurrency")
        .arg(args.max_concurrency.to_string())
        .arg("--acquire-timeout-ms")
        .arg(args.acquire_timeout_ms.to_string())
        .arg("--spec-prewarm-min-ms")
        .arg(args.spec_prewarm_min_ms.to_string())
        .arg("--spec-prewarm-max-ms")
        .arg(args.spec_prewarm_max_ms.to_string())
        .arg("--cold-ttfa-min-ms")
        .arg(args.cold_ttfa_min_ms.to_string())
        .arg("--cold-ttfa-max-ms")
        .arg(args.cold_ttfa_max_ms.to_string())
        .arg("--chunk-pacing-ms")
        .arg(args.chunk_pacing_ms.to_string())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .map_err(|e| format!("failed to spawn {}: {e}", bin.display()))?;

    let stdout = child.stdout.take().ok_or("gateway stdout unavailable")?;
    let mut reader = BufReader::new(stdout);
    let mut line = String::new();
    reader.read_line(&mut line)?;
    let parts: Vec<&str> = line.split_whitespace().collect();
    if parts.len() < 3 || parts[0] != "READY" {
        let _ = child.kill();
        return Err(format!("unexpected gateway startup line: {line:?}").into());
    }
    let url = parts[1].to_string();
    let pid = parts[2]
        .strip_prefix("pid=")
        .and_then(|s| s.parse::<u32>().ok())
        .unwrap_or_else(|| child.id());
    Ok((child, url, pid))
}

async fn connect_ws_nodelay(
    url: &str,
) -> Result<
    tokio_tungstenite::WebSocketStream<TcpStream>,
    Box<dyn std::error::Error + Send + Sync>,
> {
    let addr = url
        .strip_prefix("ws://")
        .ok_or_else(|| format!("expected ws:// url, got {url}"))?
        .split('/')
        .next()
        .unwrap_or("");
    let stream = TcpStream::connect(addr).await?;
    stream.set_nodelay(true)?;
    let (ws, _) = client_async(url, stream).await?;
    Ok(ws)
}

async fn send_control(
    sink: &mut futures_util::stream::SplitSink<
        tokio_tungstenite::WebSocketStream<TcpStream>,
        Message,
    >,
    stats: &mut ClientStats,
    control: &ClientControl,
) -> Result<(), tokio_tungstenite::tungstenite::Error> {
    let payload = serde_json::to_string(control).unwrap();
    stats.frames_sent += 1;
    sink.send(Message::Text(payload.into())).await
}

async fn run_client_worker(
    client_id: usize,
    url: String,
    deadline: Instant,
    barge_in_ratio: f64,
) -> ClientStats {
    let mut stats = ClientStats::default();
    let mut rng = XorShift64::new(0x5EED_CAFE_0001u64 ^ ((client_id as u64 + 1) * 0x9E37_79B9));
    let voiced_pcm = synthetic_voiced_pcm(client_id as u64);

    // Slight connection stagger (0..120ms) to avoid artificial SYN burst while ramping to 128 active sockets fast.
    let stagger_ms = (client_id as u64) % 120;
    tokio::time::sleep(Duration::from_millis(stagger_ms)).await;

    let ws_stream = match connect_ws_nodelay(&url).await {
        Ok(ws) => ws,
        Err(err) => {
            eprintln!("client {client_id} connect failed: {err}");
            return stats;
        }
    };
    let (mut sink, mut stream) = ws_stream.split();

    let mut turn_id: u64 = 0;
    let mut min_valid_gen: u64 = 0;

    while Instant::now() < deadline {
        turn_id += 1;
        stats.turns_attempted += 1;

        if send_control(
            &mut sink,
            &mut stats,
            &ClientControl::TurnStart {
                turn_id,
                client_ts_us: 0,
                hint: None,
            },
        )
        .await
        .is_err()
        {
            break;
        }

        // Wait for TurnAccepted or BackpressureRejected.
        let mut active_gen = 0u64;
        let mut rejected = false;
        while let Some(Ok(msg)) = stream.next().await {
            stats.frames_received += 1;
            match msg {
                Message::Text(txt) => {
                    if let Ok(ev) = serde_json::from_str::<ServerEvent>(&txt) {
                        match ev {
                            ServerEvent::TurnAccepted {
                                turn_id: tid,
                                generation,
                                ws_ingress_us,
                                semaphore_wait_us,
                            } if tid == turn_id => {
                                stats.ws_ingress_us.push(ws_ingress_us);
                                stats.semaphore_wait_us.push(semaphore_wait_us);
                                active_gen = generation;
                                min_valid_gen = min_valid_gen.max(generation);
                                break;
                            }
                            ServerEvent::BackpressureRejected {
                                turn_id: tid,
                                queue_wait_us,
                                ..
                            } if tid == turn_id => {
                                stats.backpressure_rejections += 1;
                                stats.semaphore_wait_us.push(queue_wait_us);
                                rejected = true;
                                break;
                            }
                            ServerEvent::AudioCommit { generation, .. }
                            | ServerEvent::TurnComplete { generation, .. }
                            | ServerEvent::SpeculativePrepared { generation, .. }
                                if generation < min_valid_gen =>
                            {
                                stats.stale_overwrites_detected += 1;
                            }
                            _ => {}
                        }
                    }
                }
                Message::Binary(bin) => {
                    if let Ok(frame) = decode_pcm_egress(&bin) {
                        stats.audio_bytes_received += frame.pcm.len() as u64;
                        if frame.generation < min_valid_gen {
                            stats.stale_overwrites_detected += 1;
                        }
                    }
                }
                Message::Close(_) => return stats,
                _ => {}
            }
        }

        if rejected || active_gen == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
            continue;
        }

        // Stream initial binary PCM chunks (2 chunks x 640B = 40ms audio).
        for seq in 0..2u32 {
            let bin = encode_pcm_ingress(turn_id, seq, &voiced_pcm);
            stats.frames_sent += 1;
            if sink.send(Message::Binary(bin.into())).await.is_err() {
                return stats;
            }
        }

        let roll = rng.next_f64();
        let half_barge = barge_in_ratio * 0.5;

        if roll < half_barge {
            // Scenario A (~15%): Mid-utterance ASR partial revision triggering `discard_candidate`,
            // followed by clean completion of the revised turn.
            let draft = format!("draft-c{client_id}-t{turn_id}");
            let revised = if rng.next_f64() < 0.5 {
                hot_utterance(rng.next_u64())
            } else {
                format!("revised-c{client_id}-t{turn_id}")
            };

            if send_control(
                &mut sink,
                &mut stats,
                &ClientControl::AsrPartial {
                    turn_id,
                    revision: 1,
                    text: draft,
                    stable: true,
                    confidence: 0.78,
                },
            )
            .await
            .is_err()
            {
                break;
            }

            // Give speculative worker a few ms to enter in-flight pre-warm.
            tokio::time::sleep(Duration::from_millis(4 + (rng.next_u64() % 6))).await;

            // Send revised partial -> forces race-free `discard_candidate`.
            if send_control(
                &mut sink,
                &mut stats,
                &ClientControl::AsrPartial {
                    turn_id,
                    revision: 2,
                    text: revised.clone(),
                    stable: true,
                    confidence: 0.94,
                },
            )
            .await
            .is_err()
            {
                break;
            }

            // Stream 1 more PCM frame while revised speculative candidate pre-warms.
            let bin = encode_pcm_ingress(turn_id, 2, &voiced_pcm);
            stats.frames_sent += 1;
            if sink.send(Message::Binary(bin.into())).await.is_err() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(12)).await;

            if send_control(
                &mut sink,
                &mut stats,
                &ClientControl::TurnEnd {
                    turn_id,
                    final_text: Some(revised),
                    client_ts_us: 0,
                },
            )
            .await
            .is_err()
            {
                break;
            }

            // Drain until TurnComplete, checking monotonic generation fences strictly.
            while let Some(Ok(msg)) = stream.next().await {
                stats.frames_received += 1;
                match msg {
                    Message::Text(txt) => {
                        if let Ok(ev) = serde_json::from_str::<ServerEvent>(&txt) {
                            match ev {
                                ServerEvent::DiscardCandidate {
                                    generation,
                                    cancel_cleanup_us,
                                    ..
                                } => {
                                    stats.asr_revisions_discarded += 1;
                                    stats.cancel_cleanup_us.push(cancel_cleanup_us);
                                    min_valid_gen = min_valid_gen.max(generation);
                                }
                                ServerEvent::AudioCommit {
                                    generation, ttfa_us, ..
                                } => {
                                    if generation < min_valid_gen {
                                        stats.stale_overwrites_detected += 1;
                                    } else {
                                        stats.revised_turn_ttfa_us.push(ttfa_us);
                                    }
                                }
                                ServerEvent::TurnComplete {
                                    turn_id: tid,
                                    generation,
                                    stage_metrics,
                                    ..
                                } => {
                                    if generation < min_valid_gen {
                                        stats.stale_overwrites_detected += 1;
                                    }
                                    if tid == turn_id {
                                        stats.turns_completed += 1;
                                        if stage_metrics.speculative_hit {
                                            stats.speculative_hits += 1;
                                            if stage_metrics.cache_reused {
                                                stats.cache_reuses += 1;
                                            }
                                            stats.speculative_hit_us.push(stage_metrics.ttfa_us);
                                        } else {
                                            stats.cold_turns += 1;
                                            stats.cold_turn_us.push(stage_metrics.ttfa_us);
                                        }
                                        stats.total_turn_us.push(stage_metrics.total_turn_us);
                                        break;
                                    }
                                }
                                ServerEvent::SpeculativePrepared { generation, .. }
                                    if generation < min_valid_gen =>
                                {
                                    stats.stale_overwrites_detected += 1;
                                }
                                _ => {}
                            }
                        }
                    }
                    Message::Binary(bin) => {
                        if let Ok(frame) = decode_pcm_egress(&bin) {
                            stats.audio_bytes_received += frame.pcm.len() as u64;
                            if frame.generation < min_valid_gen {
                                stats.stale_overwrites_detected += 1;
                            }
                        }
                    }
                    Message::Close(_) => return stats,
                    _ => {}
                }
            }
        } else if roll < barge_in_ratio {
            // Scenario B (~15%): Full-duplex mid-playback Barge-In while TTS PCM audio is streaming!
            let utterance = hot_utterance(rng.next_u64());
            if send_control(
                &mut sink,
                &mut stats,
                &ClientControl::AsrPartial {
                    turn_id,
                    revision: 1,
                    text: utterance.clone(),
                    stable: true,
                    confidence: 0.90,
                },
            )
            .await
            .is_err()
            {
                break;
            }
            if send_control(
                &mut sink,
                &mut stats,
                &ClientControl::TurnEnd {
                    turn_id,
                    final_text: Some(utterance),
                    client_ts_us: 0,
                },
            )
            .await
            .is_err()
            {
                break;
            }

            // Wait for AudioCommit (or 1st binary audio chunk), then fire BargeIn mid-stream!
            let mut barge_sent_at: Option<Instant> = None;
            while let Some(Ok(msg)) = stream.next().await {
                stats.frames_received += 1;
                match msg {
                    Message::Text(txt) => {
                        if let Ok(ev) = serde_json::from_str::<ServerEvent>(&txt) {
                            match ev {
                                ServerEvent::AudioCommit { generation, .. } => {
                                    if generation < min_valid_gen {
                                        stats.stale_overwrites_detected += 1;
                                    }
                                    if barge_sent_at.is_none() {
                                        barge_sent_at = Some(Instant::now());
                                        if send_control(
                                            &mut sink,
                                            &mut stats,
                                            &ClientControl::BargeIn {
                                                turn_id,
                                                reason: "user_barge_in_playback".to_string(),
                                                client_ts_us: 0,
                                            },
                                        )
                                        .await
                                        .is_err()
                                        {
                                            return stats;
                                        }
                                    }
                                }
                                ServerEvent::TurnCancelled {
                                    generation,
                                    cancel_cleanup_us,
                                    ..
                                } => {
                                    stats.turns_cancelled_barge_in += 1;
                                    stats.cancel_cleanup_us.push(cancel_cleanup_us);
                                    if let Some(t0) = barge_sent_at {
                                        stats
                                            .barge_in_e2e_us
                                            .push(t0.elapsed().as_micros() as u64);
                                    }
                                    min_valid_gen = min_valid_gen.max(generation);
                                    break;
                                }
                                ServerEvent::TurnComplete {
                                    turn_id: tid,
                                    generation,
                                    ..
                                } => {
                                    if generation < min_valid_gen {
                                        stats.stale_overwrites_detected += 1;
                                    }
                                    // If turn finished right before barge-in was sent, send no barge-in and move on.
                                    if tid == turn_id && barge_sent_at.is_none() {
                                        stats.turns_completed += 1;
                                        break;
                                    }
                                }
                                _ => {}
                            }
                        }
                    }
                    Message::Binary(bin) => {
                        if let Ok(frame) = decode_pcm_egress(&bin) {
                            stats.audio_bytes_received += frame.pcm.len() as u64;
                            if frame.generation < min_valid_gen {
                                stats.stale_overwrites_detected += 1;
                            }
                        }
                    }
                    Message::Close(_) => return stats,
                    _ => {}
                }
            }
        } else if roll < barge_in_ratio + (1.0 - barge_in_ratio) * 0.5 {
            // Scenario C (~35%): Normal turn with matching speculative pre-search hit
            // (half recurring hot utterances for cache reuse, half fresh pre-warmed utterances).
            let utterance = if rng.next_f64() < 0.55 {
                hot_utterance(rng.next_u64())
            } else {
                format!("spec-c{client_id}-t{turn_id}")
            };

            if send_control(
                &mut sink,
                &mut stats,
                &ClientControl::AsrPartial {
                    turn_id,
                    revision: 1,
                    text: utterance.clone(),
                    stable: true,
                    confidence: 0.92,
                },
            )
            .await
            .is_err()
            {
                break;
            }

            // Continue streaming 2 PCM frames while speculative worker pre-warms in parallel.
            for seq in 2..4u32 {
                tokio::time::sleep(Duration::from_millis(8)).await;
                let bin = encode_pcm_ingress(turn_id, seq, &voiced_pcm);
                stats.frames_sent += 1;
                if sink.send(Message::Binary(bin.into())).await.is_err() {
                    return stats;
                }
            }

            if send_control(
                &mut sink,
                &mut stats,
                &ClientControl::TurnEnd {
                    turn_id,
                    final_text: Some(utterance),
                    client_ts_us: 0,
                },
            )
            .await
            .is_err()
            {
                break;
            }

            while let Some(Ok(msg)) = stream.next().await {
                stats.frames_received += 1;
                match msg {
                    Message::Text(txt) => {
                        if let Ok(ev) = serde_json::from_str::<ServerEvent>(&txt) {
                            match ev {
                                ServerEvent::AudioCommit { generation, .. }
                                | ServerEvent::SpeculativePrepared { generation, .. } => {
                                    if generation < min_valid_gen {
                                        stats.stale_overwrites_detected += 1;
                                    }
                                }
                                ServerEvent::TurnComplete {
                                    turn_id: tid,
                                    generation,
                                    stage_metrics,
                                    ..
                                } => {
                                    if generation < min_valid_gen {
                                        stats.stale_overwrites_detected += 1;
                                    }
                                    if tid == turn_id {
                                        stats.turns_completed += 1;
                                        if stage_metrics.speculative_hit {
                                            stats.speculative_hits += 1;
                                            if stage_metrics.cache_reused {
                                                stats.cache_reuses += 1;
                                            }
                                            stats.speculative_hit_us.push(stage_metrics.ttfa_us);
                                        } else {
                                            stats.cold_turns += 1;
                                            stats.cold_turn_us.push(stage_metrics.ttfa_us);
                                        }
                                        stats.total_turn_us.push(stage_metrics.total_turn_us);
                                        break;
                                    }
                                }
                                _ => {}
                            }
                        }
                    }
                    Message::Binary(bin) => {
                        if let Ok(frame) = decode_pcm_egress(&bin) {
                            stats.audio_bytes_received += frame.pcm.len() as u64;
                            if frame.generation < min_valid_gen {
                                stats.stale_overwrites_detected += 1;
                            }
                        }
                    }
                    Message::Close(_) => return stats,
                    _ => {}
                }
            }
        } else {
            // Scenario D (~35%): Cold turn baseline (uncached unique final utterance, no speculative warm).
            let utterance = format!("cold-unique-c{client_id}-t{turn_id}");
            let bin = encode_pcm_ingress(turn_id, 2, &voiced_pcm);
            stats.frames_sent += 1;
            if sink.send(Message::Binary(bin.into())).await.is_err() {
                break;
            }
            if send_control(
                &mut sink,
                &mut stats,
                &ClientControl::TurnEnd {
                    turn_id,
                    final_text: Some(utterance),
                    client_ts_us: 0,
                },
            )
            .await
            .is_err()
            {
                break;
            }

            while let Some(Ok(msg)) = stream.next().await {
                stats.frames_received += 1;
                match msg {
                    Message::Text(txt) => {
                        if let Ok(ev) = serde_json::from_str::<ServerEvent>(&txt) {
                            match ev {
                                ServerEvent::AudioCommit { generation, .. } => {
                                    if generation < min_valid_gen {
                                        stats.stale_overwrites_detected += 1;
                                    }
                                }
                                ServerEvent::TurnComplete {
                                    turn_id: tid,
                                    generation,
                                    stage_metrics,
                                    ..
                                } => {
                                    if generation < min_valid_gen {
                                        stats.stale_overwrites_detected += 1;
                                    }
                                    if tid == turn_id {
                                        stats.turns_completed += 1;
                                        if stage_metrics.speculative_hit {
                                            stats.speculative_hits += 1;
                                            stats.speculative_hit_us.push(stage_metrics.ttfa_us);
                                        } else {
                                            stats.cold_turns += 1;
                                            stats.cold_turn_us.push(stage_metrics.ttfa_us);
                                        }
                                        stats.total_turn_us.push(stage_metrics.total_turn_us);
                                        break;
                                    }
                                }
                                _ => {}
                            }
                        }
                    }
                    Message::Binary(bin) => {
                        if let Ok(frame) = decode_pcm_egress(&bin) {
                            stats.audio_bytes_received += frame.pcm.len() as u64;
                            if frame.generation < min_valid_gen {
                                stats.stale_overwrites_detected += 1;
                            }
                        }
                    }
                    Message::Close(_) => return stats,
                    _ => {}
                }
            }
        }
    }

    let _ = sink.send(Message::Close(None)).await;
    stats
}

async fn fetch_gateway_snapshot(url: &str) -> Option<GatewaySnapshotPayload> {
    let ws = connect_ws_nodelay(url).await.ok()?;
    let (mut sink, mut stream) = ws.split();
    let req = serde_json::to_string(&ClientControl::StatsRequest).ok()?;
    sink.send(Message::Text(req.into())).await.ok()?;
    while let Some(Ok(msg)) = stream.next().await {
        if let Message::Text(txt) = msg {
            if let Ok(ServerEvent::GatewaySnapshot(snap)) = serde_json::from_str(&txt) {
                let _ = sink.send(Message::Close(None)).await;
                return Some(snap);
            }
        }
    }
    None
}

fn generate_svg_chart(report: &BenchmarkReport) -> String {
    let w = 1120.0f64;
    let h = 620.0f64;

    // Left panel: Latency bars (ms) for key paths.
    let items: Vec<(&str, f64, f64, f64, &str)> = vec![
        (
            "Cold Turn TTFA",
            report.latencies.cold_turn_us.p50_us as f64 / 1000.0,
            report.latencies.cold_turn_us.p95_us as f64 / 1000.0,
            report.latencies.cold_turn_us.p99_us as f64 / 1000.0,
            "#ef4444",
        ),
        (
            "Revised Turn TTFA",
            report.latencies.revised_turn_ttfa_us.p50_us as f64 / 1000.0,
            report.latencies.revised_turn_ttfa_us.p95_us as f64 / 1000.0,
            report.latencies.revised_turn_ttfa_us.p99_us as f64 / 1000.0,
            "#f59e0b",
        ),
        (
            "Speculative Hit TTFA",
            report.latencies.speculative_hit_us.p50_us as f64 / 1000.0,
            report.latencies.speculative_hit_us.p95_us as f64 / 1000.0,
            report.latencies.speculative_hit_us.p99_us as f64 / 1000.0,
            "#10b981",
        ),
        (
            "Semaphore Queue Wait",
            report.latencies.semaphore_wait_us.p50_us as f64 / 1000.0,
            report.latencies.semaphore_wait_us.p95_us as f64 / 1000.0,
            report.latencies.semaphore_wait_us.p99_us as f64 / 1000.0,
            "#3b82f6",
        ),
        (
            "Barge-In E2E Cancel",
            report.latencies.barge_in_e2e_us.p50_us as f64 / 1000.0,
            report.latencies.barge_in_e2e_us.p95_us as f64 / 1000.0,
            report.latencies.barge_in_e2e_us.p99_us as f64 / 1000.0,
            "#8b5cf6",
        ),
        (
            "Cancel Cleanup (Server)",
            report.latencies.cancel_cleanup_us.p50_us as f64 / 1000.0,
            report.latencies.cancel_cleanup_us.p95_us as f64 / 1000.0,
            report.latencies.cancel_cleanup_us.p99_us as f64 / 1000.0,
            "#06b6d4",
        ),
    ];

    let max_ms = items
        .iter()
        .map(|x| x.3)
        .fold(10.0f64, f64::max)
        * 1.15;

    let mut bars_svg = String::new();
    let bar_x = 188.0f64;
    let bar_max_w = 270.0f64;
    for (idx, (label, p50, p95, p99, color)) in items.iter().enumerate() {
        let y = 165.0 + (idx as f64) * 66.0;
        let w50 = ((*p50 / max_ms) * bar_max_w).clamp(2.0, bar_max_w);
        let w95 = ((*p95 / max_ms) * bar_max_w).clamp(2.0, bar_max_w);
        let w99 = ((*p99 / max_ms) * bar_max_w).clamp(2.0, bar_max_w);
        let label_txt = if *p99 < 0.2 {
            format!(
                "P50 {:.0} us | P95 {:.0} us | P99 {:.0} us",
                p50 * 1000.0,
                p95 * 1000.0,
                p99 * 1000.0
            )
        } else {
            format!("P50 {p50:.2} | P95 {p95:.2} | P99 {p99:.2} ms")
        };
        bars_svg.push_str(&format!(
            r##"  <text x="34" y="{ty}" fill="#e2e8f0" font-size="12.5" font-weight="600">{label}</text>
  <rect x="{bar_x}" y="{y0}" width="{w99:.1}" height="10" rx="3" fill="{color}" fill-opacity="0.28"/>
  <rect x="{bar_x}" y="{y1}" width="{w95:.1}" height="10" rx="3" fill="{color}" fill-opacity="0.58"/>
  <rect x="{bar_x}" y="{y2}" width="{w50:.1}" height="12" rx="3" fill="{color}"/>
  <text x="{lx:.1}" y="{lt}" fill="#cbd5e1" font-size="11" font-family="monospace">{label_txt}</text>
"##,
            ty = y + 10.0,
            y0 = y - 8.0,
            y1 = y + 4.0,
            y2 = y + 16.0,
            lx = bar_x,
            lt = y + 42.0,
        ));
    }

    // Right panel: RSS Memory over time curve.
    let plot_x = 610.0f64;
    let plot_y = 175.0f64;
    let plot_w = 465.0f64;
    let plot_h = 260.0f64;

    let max_t = report
        .memory
        .samples
        .last()
        .map(|s| s.elapsed_sec)
        .unwrap_or(1.0)
        .max(1.0);
    let max_rss = report
        .memory
        .samples
        .iter()
        .map(|s| s.rss_mb)
        .fold(16.0f64, f64::max)
        * 1.35;

    let mut poly_points = String::new();
    for s in &report.memory.samples {
        let px = plot_x + (s.elapsed_sec / max_t) * plot_w;
        let py = plot_y + plot_h - (s.rss_mb / max_rss) * plot_h;
        poly_points.push_str(&format!("{px:.1},{py:.1} "));
    }

    let mut area_points = format!("{plot_x:.1},{:.1} ", plot_y + plot_h);
    area_points.push_str(&poly_points);
    area_points.push_str(&format!("{:.1},{:.1}", plot_x + plot_w, plot_y + plot_h));

    let mut y_grid = String::new();
    for step in 0..=4 {
        let frac = step as f64 / 4.0;
        let gy = plot_y + plot_h - frac * plot_h;
        let val = frac * max_rss;
        y_grid.push_str(&format!(
            r##"  <line x1="{plot_x}" y1="{gy:.1}" x2="{x2}" y2="{gy:.1}" stroke="#334155" stroke-dasharray="3,4" stroke-width="1"/>
  <text x="{tx}" y="{ty:.1}" fill="#94a3b8" font-size="11" text-anchor="end" font-family="monospace">{val:.1} MB</text>
"##,
            x2 = plot_x + plot_w,
            tx = plot_x - 8.0,
            ty = gy + 4.0,
        ));
    }

    format!(
        r##"<svg xmlns="http://www.w3.org/2000/svg" width="{w}" height="{h}" viewBox="0 0 {w} {h}">
  <rect width="{w}" height="{h}" fill="#0f172a" rx="14"/>
  <rect x="20" y="18" width="1080" height="86" fill="#1e293b" rx="10" stroke="#334155"/>
  <text x="38" y="48" fill="#f8fafc" font-size="20" font-weight="700" font-family="system-ui, -apple-system, sans-serif">Rust Full-Duplex Streaming Voice Gateway — {clients}-Client Sustained Load Benchmark</text>
  <text x="38" y="72" fill="#94a3b8" font-size="12.5" font-family="monospace">Synthetic Local Loopback (--release) | {dur:.1}s | {turns} turns ({tps:.1} turns/s) | {barge} barge-in/revisions ({br:.1}%) | {stale} stale overwrites</text>
  <text x="38" y="92" fill="#64748b" font-size="11.5" font-family="monospace">Host: {cpu} ({cpus} vCPUs) | Semaphore Cap: {cap} | WS Ingress P50/P99: {ing50}/{ing99} us | Total Frames: {frames} ({fps:.0} frames/s)</text>

  <!-- Left Panel -->
  <rect x="20" y="118" width="500" height="478" fill="#1e293b" rx="10" stroke="#334155"/>
  <text x="34" y="144" fill="#f1f5f9" font-size="14.5" font-weight="700" font-family="system-ui, sans-serif">Split-Stage &amp; Path Latencies (P50 solid / P95 mid / P99 pale)</text>
{bars_svg}
  <!-- Right Panel -->
  <rect x="536" y="118" width="564" height="478" fill="#1e293b" rx="10" stroke="#334155"/>
  <text x="556" y="144" fill="#f1f5f9" font-size="14.5" font-weight="700" font-family="system-ui, sans-serif">Gateway Process RSS Memory Stability (1s /proc VmRSS)</text>
{y_grid}
  <line x1="{plot_x}" y1="{plot_y}" x2="{plot_x}" y2="{y_bot}" stroke="#475569" stroke-width="1.5"/>
  <line x1="{plot_x}" y1="{y_bot}" x2="{x_right}" y2="{y_bot}" stroke="#475569" stroke-width="1.5"/>
  <polygon points="{area_points}" fill="#10b981" fill-opacity="0.16"/>
  <polyline points="{poly_points}" fill="none" stroke="#10b981" stroke-width="2.5"/>
  <text x="{plot_x}" y="{x_lbl_y}" fill="#94a3b8" font-size="11" font-family="monospace">0s</text>
  <text x="{x_mid}" y="{x_lbl_y}" fill="#94a3b8" font-size="11" text-anchor="middle" font-family="monospace">{t_mid:.0}s</text>
  <text x="{x_right}" y="{x_lbl_y}" fill="#94a3b8" font-size="11" text-anchor="end" font-family="monospace">{max_t:.0}s</text>

  <!-- Right Panel KPI Box -->
  <rect x="556" y="472" width="524" height="106" fill="#0f172a" rx="8" stroke="#334155"/>
  <text x="572" y="497" fill="#10b981" font-size="12.5" font-weight="700" font-family="monospace">MEMORY &amp; RACE-SAFETY VERIFICATION</text>
  <text x="572" y="519" fill="#e2e8f0" font-size="10.5" font-family="monospace">RSS: cold {r_start:.2} MB | warm(5s) {r_steady:.2} MB -&gt; peak {r_peak:.2} MB -&gt; end {r_end:.2} MB</text>
  <text x="572" y="540" fill="#e2e8f0" font-size="10.5" font-family="monospace">Steady Drift: {r_drift:+.2} MB | Post-Close: {r_post:.2} MB | Client Stale Overwrites: {stale}</text>
  <text x="572" y="561" fill="#e2e8f0" font-size="10.5" font-family="monospace">Spec Hits: {spec_hits} (Cache Reuses: {cache_reuses}) | Cold: {cold_turns} | Srv Drops: {srv_drop}</text>
</svg>
"##,
        clients = report.config.concurrent_clients,
        dur = report.config.actual_duration_secs,
        turns = report.totals.turns_attempted,
        tps = report.totals.turns_per_sec,
        barge = report.totals.total_barge_in_and_revision_events,
        br = report.totals.effective_barge_in_ratio * 100.0,
        stale = report.totals.stale_overwrites_client_detected,
        cpu = report.environment.cpu_model,
        cpus = report.environment.logical_cpus,
        cap = report.config.max_concurrent_turns,
        ing50 = report.latencies.ws_ingress_us.p50_us,
        ing99 = report.latencies.ws_ingress_us.p99_us,
        frames = report.totals.total_frames,
        fps = report.totals.frames_per_sec,
        y_bot = plot_y + plot_h,
        x_right = plot_x + plot_w,
        x_mid = plot_x + plot_w / 2.0,
        x_lbl_y = plot_y + plot_h + 18.0,
        t_mid = max_t / 2.0,
        r_start = report.memory.start_rss_mb,
        r_steady = report.memory.steady_state_start_rss_mb,
        r_drift = report.memory.steady_state_drift_mb,
        r_peak = report.memory.peak_rss_mb,
        r_end = report.memory.end_rss_mb,
        r_post = report.memory.post_disconnect_rss_mb,
        srv_drop = report.totals.stale_egress_frames_dropped_server,
        spec_hits = report.totals.speculative_hits,
        cache_reuses = report.totals.cache_reuses,
        cold_turns = report.totals.cold_turns,
    )
}

fn print_ascii_summary(report: &BenchmarkReport) {
    println!("\n=====================================================================================");
    println!(
        "  RUST FULL-DUPLEX VOICE GATEWAY — {}-CLIENT SUSTAINED BENCHMARK (SYNTHETIC LOCAL)",
        report.config.concurrent_clients
    );
    println!("=====================================================================================");
    println!(
        "  Duration: {:.2}s | Semaphore Cap: {} | CPU: {} ({} vCPUs)",
        report.config.actual_duration_secs,
        report.config.max_concurrent_turns,
        report.environment.cpu_model,
        report.environment.logical_cpus
    );
    println!(
        "  Turns Attempted: {} ({:.1} turns/s) | Completed: {} | Barge-In Cancels: {} | ASR Discards: {}",
        report.totals.turns_attempted,
        report.totals.turns_per_sec,
        report.totals.turns_completed,
        report.totals.turns_cancelled_barge_in,
        report.totals.asr_revisions_discarded
    );
    println!(
        "  Speculative Hits: {} (Cache Reuses: {}) | Cold Turns: {} | Backpressure Rejects: {}",
        report.totals.speculative_hits,
        report.totals.cache_reuses,
        report.totals.cold_turns,
        report.totals.backpressure_rejections
    );
    println!(
        "  Total Frames: {} ({:.0} frames/s) | Audio Egress: {:.2} MB",
        report.totals.total_frames, report.totals.frames_per_sec, report.totals.audio_mb_received
    );
    println!(
        "  Race Safety: client_stale_overwrites={} | server_stale_egress_dropped={}",
        report.totals.stale_overwrites_client_detected,
        report.totals.stale_egress_frames_dropped_server
    );
    println!("-------------------------------------------------------------------------------------");
    println!(
        "  {:<28} {:>8} {:>10} {:>10} {:>10} {:>10}",
        "Stage / Metric", "Samples", "P50", "P95", "P99", "Max"
    );
    println!("-------------------------------------------------------------------------------------");
    let row_us = |name: &str, s: &LatencySummary| {
        println!(
            "  {:<28} {:>8} {:>8}us {:>8}us {:>8}us {:>8}us",
            name, s.count, s.p50_us, s.p95_us, s.p99_us, s.max_us
        );
    };
    let row_ms = |name: &str, s: &LatencySummary| {
        println!(
            "  {:<28} {:>8} {:>8.2}ms {:>8.2}ms {:>8.2}ms {:>8.2}ms",
            name,
            s.count,
            s.p50_us as f64 / 1000.0,
            s.p95_us as f64 / 1000.0,
            s.p99_us as f64 / 1000.0,
            s.max_us as f64 / 1000.0
        );
    };
    row_us("ws_ingress_us", &report.latencies.ws_ingress_us);
    row_us("semaphore_wait_us", &report.latencies.semaphore_wait_us);
    row_us("cancel_cleanup_us", &report.latencies.cancel_cleanup_us);
    row_ms("barge_in_e2e_ms", &report.latencies.barge_in_e2e_us);
    row_ms("speculative_hit_ms (TTFA)", &report.latencies.speculative_hit_us);
    row_ms("cold_turn_ms (TTFA)", &report.latencies.cold_turn_us);
    row_ms("revised_turn_ms (TTFA)", &report.latencies.revised_turn_ttfa_us);
    row_ms("total_turn_ms", &report.latencies.total_turn_us);
    println!("-------------------------------------------------------------------------------------");
    println!(
        "  Gateway RSS ({}): cold={:.2} MB | warm(steady)={:.2} MB -> peak={:.2} MB -> end={:.2} MB | post-disconnect={:.2} MB (steady drift={:+.2} MB)",
        report.memory.measured_target,
        report.memory.start_rss_mb,
        report.memory.steady_state_start_rss_mb,
        report.memory.peak_rss_mb,
        report.memory.end_rss_mb,
        report.memory.post_disconnect_rss_mb,
        report.memory.steady_state_drift_mb
    );
    if let Some(ref snap) = report.gateway_post_run_snapshot {
        println!(
            "  Post-Run Gateway Leak Check: active_turns={} | waiting={} | cache_entries={} | peak_concurrent_turns={}",
            snap.active_turns, snap.waiting_turns, snap.cache_entries, snap.peak_concurrent_turns
        );
    }
    println!("=====================================================================================\n");
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = BenchArgs::parse();

    if let Some(ref json_path) = args.render_svg_from {
        let raw = std::fs::read_to_string(json_path)?;
        let report: BenchmarkReport = serde_json::from_str(&raw)?;
        if let Some(parent) = args.out_svg.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)?;
            }
        }
        std::fs::write(&args.out_svg, generate_svg_chart(&report))?;
        println!(
            "Re-rendered SVG chart from {} to {}",
            json_path.display(),
            args.out_svg.display()
        );
        return Ok(());
    }

    let mut spawned_child: Option<Child> = None;
    let (ws_url, monitored_pid, measured_target) = if let Some(ref url) = args.target_url {
        (url.clone(), None, "load_bench_self".to_string())
    } else {
        let (child, url, pid) = spawn_gateway(&args)?;
        spawned_child = Some(child);
        (url, Some(pid), format!("voice-gateway (pid={pid})"))
    };

    // Baseline RSS before 128 clients connect.
    let initial_rss = read_process_rss_kb(monitored_pid).unwrap_or((0, 0));
    let start_rss_mb = initial_rss.0 as f64 / 1024.0;

    let stop_sampler = Arc::new(AtomicBool::new(false));
    let stop_flag = Arc::clone(&stop_sampler);
    let bench_started = Instant::now();
    let sampler_handle = tokio::spawn(async move {
        let mut samples = Vec::new();
        while !stop_flag.load(Ordering::Relaxed) {
            if let Some((rss_kb, hwm_kb)) = read_process_rss_kb(monitored_pid) {
                samples.push(RssSample {
                    elapsed_sec: bench_started.elapsed().as_secs_f64(),
                    rss_mb: rss_kb as f64 / 1024.0,
                    hwm_mb: hwm_kb as f64 / 1024.0,
                });
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        samples
    });

    let deadline = bench_started + Duration::from_secs(args.duration_secs);
    let mut handles = Vec::with_capacity(args.clients);
    for client_id in 0..args.clients {
        let url_clone = ws_url.clone();
        handles.push(tokio::spawn(run_client_worker(
            client_id,
            url_clone,
            deadline,
            args.barge_in_ratio,
        )));
    }

    let mut agg = ClientStats::default();
    for handle in handles {
        let st = handle.await?;
        agg.turns_attempted += st.turns_attempted;
        agg.turns_completed += st.turns_completed;
        agg.turns_cancelled_barge_in += st.turns_cancelled_barge_in;
        agg.asr_revisions_discarded += st.asr_revisions_discarded;
        agg.speculative_hits += st.speculative_hits;
        agg.cache_reuses += st.cache_reuses;
        agg.cold_turns += st.cold_turns;
        agg.backpressure_rejections += st.backpressure_rejections;
        agg.stale_overwrites_detected += st.stale_overwrites_detected;
        agg.frames_sent += st.frames_sent;
        agg.frames_received += st.frames_received;
        agg.audio_bytes_received += st.audio_bytes_received;
        agg.ws_ingress_us.extend(st.ws_ingress_us);
        agg.semaphore_wait_us.extend(st.semaphore_wait_us);
        agg.cancel_cleanup_us.extend(st.cancel_cleanup_us);
        agg.barge_in_e2e_us.extend(st.barge_in_e2e_us);
        agg.speculative_hit_us.extend(st.speculative_hit_us);
        agg.cold_turn_us.extend(st.cold_turn_us);
        agg.revised_turn_ttfa_us.extend(st.revised_turn_ttfa_us);
        agg.total_turn_us.extend(st.total_turn_us);
    }

    let actual_duration_secs = bench_started.elapsed().as_secs_f64();
    let end_rss_mb = read_process_rss_kb(monitored_pid)
        .map(|(r, _)| r as f64 / 1024.0)
        .unwrap_or(start_rss_mb);

    stop_sampler.store(true, Ordering::Relaxed);
    let rss_samples = sampler_handle.await.unwrap_or_default();

    // Give gateway 250ms to finish all TCP close teardowns, then query final server snapshot & RSS.
    tokio::time::sleep(Duration::from_millis(250)).await;
    let post_disconnect_rss_mb = read_process_rss_kb(monitored_pid)
        .map(|(r, _)| r as f64 / 1024.0)
        .unwrap_or(end_rss_mb);
    let gateway_snapshot = fetch_gateway_snapshot(&ws_url).await;

    if let Some(mut child) = spawned_child {
        let _ = child.kill();
        let _ = child.wait();
    }

    let peak_rss_mb = rss_samples
        .iter()
        .map(|s| s.rss_mb)
        .fold(start_rss_mb.max(end_rss_mb), f64::max);
    let steady_anchor_sec = if args.duration_secs >= 15 { 5.0 } else { 2.0 };
    let steady_state_start_rss_mb = rss_samples
        .iter()
        .find(|s| s.elapsed_sec >= steady_anchor_sec)
        .map(|s| s.rss_mb)
        .unwrap_or(start_rss_mb);

    let total_barge_events = agg.turns_cancelled_barge_in + agg.asr_revisions_discarded;
    let total_frames = agg.frames_sent + agg.frames_received;
    let srv_stale_dropped = gateway_snapshot
        .as_ref()
        .map(|s| s.stale_egress_frames_dropped)
        .unwrap_or(0);

    let report = BenchmarkReport {
        schema_version: "1.0".to_string(),
        benchmark_kind: "synthetic_local_loopback_concurrent_websocket".to_string(),
        timestamp_unix_secs: SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs(),
        environment: EnvironmentInfo {
            os: std::env::consts::OS.to_string(),
            arch: std::env::consts::ARCH.to_string(),
            logical_cpus: std::thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(1),
            cpu_model: read_cpu_model(),
            build_profile: if cfg!(debug_assertions) {
                "debug".to_string()
            } else {
                "release".to_string()
            },
        },
        config: BenchConfigSummary {
            concurrent_clients: args.clients,
            target_duration_secs: args.duration_secs,
            actual_duration_secs,
            max_concurrent_turns: args.max_concurrency,
            acquire_timeout_ms: args.acquire_timeout_ms,
            target_barge_in_ratio: args.barge_in_ratio,
            spec_prewarm_ms: [args.spec_prewarm_min_ms, args.spec_prewarm_max_ms],
            cold_ttfa_ms: [args.cold_ttfa_min_ms, args.cold_ttfa_max_ms],
            chunk_pacing_ms: args.chunk_pacing_ms,
        },
        totals: TotalsSummary {
            turns_attempted: agg.turns_attempted,
            turns_completed: agg.turns_completed,
            turns_cancelled_barge_in: agg.turns_cancelled_barge_in,
            asr_revisions_discarded: agg.asr_revisions_discarded,
            total_barge_in_and_revision_events: total_barge_events,
            effective_barge_in_ratio: if agg.turns_attempted > 0 {
                total_barge_events as f64 / agg.turns_attempted as f64
            } else {
                0.0
            },
            speculative_hits: agg.speculative_hits,
            cache_reuses: agg.cache_reuses,
            cold_turns: agg.cold_turns,
            backpressure_rejections: agg.backpressure_rejections,
            stale_overwrites_client_detected: agg.stale_overwrites_detected,
            stale_egress_frames_dropped_server: srv_stale_dropped,
            frames_sent: agg.frames_sent,
            frames_received: agg.frames_received,
            total_frames,
            audio_mb_received: agg.audio_bytes_received as f64 / (1024.0 * 1024.0),
            turns_per_sec: agg.turns_attempted as f64 / actual_duration_secs,
            completed_turns_per_sec: agg.turns_completed as f64 / actual_duration_secs,
            frames_per_sec: total_frames as f64 / actual_duration_secs,
        },
        latencies: LatencyBreakdown {
            ws_ingress_us: LatencySummary::from_samples(&agg.ws_ingress_us),
            semaphore_wait_us: LatencySummary::from_samples(&agg.semaphore_wait_us),
            cancel_cleanup_us: LatencySummary::from_samples(&agg.cancel_cleanup_us),
            barge_in_e2e_us: LatencySummary::from_samples(&agg.barge_in_e2e_us),
            speculative_hit_us: LatencySummary::from_samples(&agg.speculative_hit_us),
            cold_turn_us: LatencySummary::from_samples(&agg.cold_turn_us),
            revised_turn_ttfa_us: LatencySummary::from_samples(&agg.revised_turn_ttfa_us),
            total_turn_us: LatencySummary::from_samples(&agg.total_turn_us),
        },
        memory: MemorySummary {
            measured_target,
            start_rss_mb,
            steady_state_start_rss_mb,
            peak_rss_mb,
            end_rss_mb,
            post_disconnect_rss_mb,
            rss_delta_start_to_end_mb: end_rss_mb - start_rss_mb,
            steady_state_drift_mb: end_rss_mb - steady_state_start_rss_mb,
            samples: rss_samples,
        },
        gateway_post_run_snapshot: gateway_snapshot,
    };

    if let Some(parent) = args.out_json.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent)?;
        }
    }
    std::fs::write(&args.out_json, serde_json::to_string_pretty(&report)?)?;

    if let Some(parent) = args.out_svg.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent)?;
        }
    }
    std::fs::write(&args.out_svg, generate_svg_chart(&report))?;

    print_ascii_summary(&report);
    println!(
        "Saved JSON report to {} and SVG chart to {}",
        args.out_json.display(),
        args.out_svg.display()
    );

    // Fail CI / smoke run if any stale overwrite occurred!
    if report.totals.stale_overwrites_client_detected > 0 {
        return Err(format!(
            "RACE SAFETY FAILURE: detected {} stale overwrites!",
            report.totals.stale_overwrites_client_detected
        )
        .into());
    }

    Ok(())
}
