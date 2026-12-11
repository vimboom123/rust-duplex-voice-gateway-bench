use crate::admission::{AdmissionController, OwnedAdmissionPermit};
use crate::metrics::{read_process_rss_kb, GatewayMetrics};
use crate::protocol::{
    decode_pcm_ingress, encode_pcm_egress, ClientControl, GatewaySnapshotPayload, ServerEvent,
    TurnStageMetrics, VadState,
};
use crate::speculative::{utterance_hash, SpeculativeCache, SpeculativeCandidate, SpeculativePayload};
use crate::upstream::UpstreamPipeline;
use futures_util::{SinkExt, StreamExt};
use std::sync::{
    atomic::{AtomicBool, AtomicU64, Ordering},
    Arc,
};
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::WebSocketStream;

const EGRESS_QUEUE_DEPTH: usize = 64;
const EGRESS_WRITE_TIMEOUT: Duration = Duration::from_secs(5);

/// Shared gateway state injected into each per-connection full-duplex session.
pub struct GatewayContext {
    pub admission: Arc<AdmissionController>,
    pub cache: Arc<SpeculativeCache>,
    pub metrics: Arc<GatewayMetrics>,
    pub pipeline: Arc<dyn UpstreamPipeline>,
    pub idle_timeout: Duration,
}

#[derive(Debug)]
struct EgressBatch {
    generation: u64,
    gated_by_generation: bool,
    frames: Vec<Message>,
}

struct ActiveTurn {
    turn_id: u64,
    generation: u64,
    permit: Option<OwnedAdmissionPermit>,
    vad: VadState,
    candidate: Option<SpeculativeCandidate>,
    synth_cancel_tx: Option<watch::Sender<bool>>,
    synth_worker: Option<JoinHandle<()>>,
    completed: Arc<AtomicBool>,
    ws_ingress_us: u64,
    semaphore_wait_us: u64,
    cancel_cleanup_us: u64,
    barge_in_revisions: u32,
    last_partial_text: Option<String>,
    started_at: Instant,
    finalized: bool,
}

fn advance_generation(current_gen: &AtomicU64) -> u64 {
    current_gen.fetch_add(1, Ordering::AcqRel) + 1
}

fn json_message(event: &ServerEvent) -> Message {
    Message::Text(
        serde_json::to_string(event)
            .expect("ServerEvent serialization cannot fail")
            .into(),
    )
}

async fn send_event(
    egress_tx: &mpsc::Sender<EgressBatch>,
    generation: u64,
    gated_by_generation: bool,
    event: &ServerEvent,
) -> bool {
    egress_tx
        .send(EgressBatch {
            generation,
            gated_by_generation,
            frames: vec![json_message(event)],
        })
        .await
        .is_ok()
}

/// Decoupled egress writer task.
/// Before writing any generation-gated frame to the WebSocket sink, verifies that its
/// `generation` still equals the session's monotonic `current_gen` epoch token. Stale frames
/// from retired or cancelled turns are dropped before ever touching the wire.
async fn run_egress_writer<S>(
    mut sink: S,
    mut rx: mpsc::Receiver<EgressBatch>,
    current_gen: Arc<AtomicU64>,
    metrics: Arc<GatewayMetrics>,
) where
    S: futures_util::Sink<Message, Error = tokio_tungstenite::tungstenite::Error> + Unpin,
{
    while let Some(batch) = rx.recv().await {
        let mut wrote_any = false;
        let write_res = tokio::time::timeout(EGRESS_WRITE_TIMEOUT, async {
            for frame in batch.frames {
                if batch.gated_by_generation
                    && batch.generation != current_gen.load(Ordering::Acquire)
                {
                    metrics
                        .stale_egress_frames_dropped
                        .fetch_add(1, Ordering::Relaxed);
                    continue;
                }
                let frame_bytes = frame.len() as u64;
                sink.feed(frame).await?;
                metrics.total_egress_frames.fetch_add(1, Ordering::Relaxed);
                metrics
                    .total_egress_bytes
                    .fetch_add(frame_bytes, Ordering::Relaxed);
                wrote_any = true;
            }
            if wrote_any {
                sink.flush().await?;
            }
            Ok::<(), tokio_tungstenite::tungstenite::Error>(())
        })
        .await;

        match write_res {
            Ok(Ok(())) => {}
            _ => break,
        }
    }
    let _ = sink.close().await;
}

/// Cancels and deterministically awaits all background work for an active turn,
/// bumping the session epoch and releasing any held concurrency permit.
async fn retire_active_turn(
    mut turn: ActiveTurn,
    current_gen: &AtomicU64,
    reason: &str,
) -> (u64, u64, u64) {
    let started = Instant::now();
    let stale_generation = turn.generation;
    let new_generation = advance_generation(current_gen);

    if let Some(candidate) = turn.candidate.take() {
        let _ = candidate.discard_candidate(reason).await;
    }
    if let Some(cancel_tx) = turn.synth_cancel_tx.take() {
        let _ = cancel_tx.send(true);
    }
    if let Some(worker) = turn.synth_worker.take() {
        worker.abort();
        let _ = worker.await;
    }
    // Explicitly drop permit so bounded concurrency slot returns immediately.
    drop(turn.permit.take());

    let cancel_cleanup_us = started.elapsed().as_micros() as u64;
    (stale_generation, new_generation, cancel_cleanup_us)
}

/// Runs a single full-duplex WebSocket voice session until close, idle timeout, or transport error.
pub async fn handle_session<S>(ws_stream: WebSocketStream<S>, ctx: Arc<GatewayContext>)
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    ctx.metrics.active_sessions.fetch_add(1, Ordering::AcqRel);
    ctx.metrics.total_sessions.fetch_add(1, Ordering::Relaxed);

    let (ws_sink, mut ws_reader) = ws_stream.split();
    let current_gen = Arc::new(AtomicU64::new(0));
    let (egress_tx, egress_rx) = mpsc::channel::<EgressBatch>(EGRESS_QUEUE_DEPTH);

    let writer_guard = ctx.metrics.track_task();
    let writer_gen = Arc::clone(&current_gen);
    let writer_metrics = Arc::clone(&ctx.metrics);
    let writer_handle = tokio::spawn(async move {
        let _guard = writer_guard;
        run_egress_writer(ws_sink, egress_rx, writer_gen, writer_metrics).await;
    });

    let mut active_turn: Option<ActiveTurn> = None;

    loop {
        let next_msg = tokio::time::timeout(ctx.idle_timeout, ws_reader.next()).await;
        let msg = match next_msg {
            Ok(Some(Ok(m))) => m,
            Ok(Some(Err(_))) | Ok(None) | Err(_) => break,
        };

        let ingress_started = Instant::now();
        ctx.metrics
            .total_ingress_frames
            .fetch_add(1, Ordering::Relaxed);
        ctx.metrics
            .total_ingress_bytes
            .fetch_add(msg.len() as u64, Ordering::Relaxed);

        match msg {
            Message::Text(text) => {
                let control: ClientControl = match serde_json::from_str(&text) {
                    Ok(c) => c,
                    Err(err) => {
                        let gen = current_gen.load(Ordering::Acquire);
                        let _ = send_event(
                            &egress_tx,
                            gen,
                            false,
                            &ServerEvent::Error {
                                turn_id: None,
                                code: "invalid_control_json".to_string(),
                                detail: err.to_string(),
                            },
                        )
                        .await;
                        continue;
                    }
                };
                let ws_ingress_us = ingress_started.elapsed().as_micros() as u64;

                match control {
                    ClientControl::Ping { seq, client_ts_us } => {
                        let gen = current_gen.load(Ordering::Acquire);
                        if !send_event(
                            &egress_tx,
                            gen,
                            false,
                            &ServerEvent::Pong { seq, client_ts_us },
                        )
                        .await
                        {
                            break;
                        }
                    }

                    ClientControl::StatsRequest => {
                        let adm = ctx.admission.snapshot();
                        let (rss_kb, hwm_kb) = read_process_rss_kb(None)
                            .map(|(r, h)| (Some(r), Some(h)))
                            .unwrap_or((None, None));
                        let snap = GatewaySnapshotPayload {
                            active_sessions: ctx.metrics.active_sessions.load(Ordering::Acquire),
                            active_turns: adm.active_turns,
                            waiting_turns: adm.waiting_turns,
                            peak_concurrent_turns: adm.peak_concurrent_turns,
                            active_background_tasks: ctx.metrics.active_tasks(),
                            total_turns_started: ctx
                                .metrics
                                .total_turns_started
                                .load(Ordering::Relaxed),
                            total_turns_completed: ctx
                                .metrics
                                .total_turns_completed
                                .load(Ordering::Relaxed),
                            total_speculative_hits: ctx
                                .metrics
                                .total_speculative_hits
                                .load(Ordering::Relaxed),
                            total_cold_turns: ctx.metrics.total_cold_turns.load(Ordering::Relaxed),
                            total_cache_reuses: ctx
                                .metrics
                                .total_cache_reuses
                                .load(Ordering::Relaxed),
                            total_discard_candidates: ctx
                                .metrics
                                .total_discard_candidates
                                .load(Ordering::Relaxed),
                            total_barge_ins: ctx.metrics.total_barge_ins.load(Ordering::Relaxed),
                            stale_egress_frames_dropped: ctx
                                .metrics
                                .stale_egress_frames_dropped
                                .load(Ordering::Relaxed),
                            backpressure_rejections: adm.rejected_backpressure,
                            total_ingress_frames: ctx
                                .metrics
                                .total_ingress_frames
                                .load(Ordering::Relaxed),
                            total_egress_frames: ctx
                                .metrics
                                .total_egress_frames
                                .load(Ordering::Relaxed),
                            cache_entries: ctx.cache.len(),
                            rss_kb,
                            hwm_kb,
                        };
                        let gen = current_gen.load(Ordering::Acquire);
                        if !send_event(&egress_tx, gen, false, &ServerEvent::GatewaySnapshot(snap))
                            .await
                        {
                            break;
                        }
                    }

                    ClientControl::TurnStart { turn_id, .. } => {
                        if let Some(prev) = active_turn.take() {
                            if prev.completed.load(Ordering::Acquire) {
                                // Previous turn already finished cleanly; ensure worker join completes.
                                if let Some(worker) = prev.synth_worker {
                                    let _ = worker.await;
                                }
                            } else {
                                // Mid-turn supersession (implicit barge-in).
                                let prev_id = prev.turn_id;
                                let (stale_gen, new_gen, cancel_cleanup_us) =
                                    retire_active_turn(prev, &current_gen, "superseded_by_new_turn")
                                        .await;
                                ctx.metrics.total_barge_ins.fetch_add(1, Ordering::Relaxed);
                                ctx.metrics
                                    .total_discard_candidates
                                    .fetch_add(1, Ordering::Relaxed);
                                if !send_event(
                                    &egress_tx,
                                    new_gen,
                                    false,
                                    &ServerEvent::TurnCancelled {
                                        turn_id: prev_id,
                                        generation: new_gen,
                                        stale_generation: stale_gen,
                                        reason: "superseded_by_new_turn".to_string(),
                                        cancel_cleanup_us,
                                    },
                                )
                                .await
                                {
                                    break;
                                }
                            }
                        }

                        match ctx.admission.acquire().await {
                            Ok((permit, semaphore_wait_us)) => {
                                let generation = advance_generation(&current_gen);
                                ctx.metrics
                                    .total_turns_started
                                    .fetch_add(1, Ordering::Relaxed);
                                active_turn = Some(ActiveTurn {
                                    turn_id,
                                    generation,
                                    permit: Some(permit),
                                    vad: VadState::default(),
                                    candidate: None,
                                    synth_cancel_tx: None,
                                    synth_worker: None,
                                    completed: Arc::new(AtomicBool::new(false)),
                                    ws_ingress_us,
                                    semaphore_wait_us,
                                    cancel_cleanup_us: 0,
                                    barge_in_revisions: 0,
                                    last_partial_text: None,
                                    started_at: Instant::now(),
                                    finalized: false,
                                });
                                if !send_event(
                                    &egress_tx,
                                    generation,
                                    false,
                                    &ServerEvent::TurnAccepted {
                                        turn_id,
                                        generation,
                                        ws_ingress_us,
                                        semaphore_wait_us,
                                    },
                                )
                                .await
                                {
                                    break;
                                }
                            }
                            Err(bp) => {
                                let gen = current_gen.load(Ordering::Acquire);
                                if !send_event(
                                    &egress_tx,
                                    gen,
                                    false,
                                    &ServerEvent::BackpressureRejected {
                                        turn_id,
                                        queue_wait_us: bp.waited_us,
                                        active_turns: bp.active_turns,
                                        max_concurrent_turns: bp.max_concurrent_turns,
                                    },
                                )
                                .await
                                {
                                    break;
                                }
                            }
                        }
                    }

                    ClientControl::AsrPartial {
                        turn_id,
                        revision,
                        text,
                        stable,
                        confidence,
                    } => {
                        let Some(turn) = active_turn.as_mut() else {
                            continue;
                        };
                        if turn.turn_id != turn_id || turn.finalized {
                            continue;
                        }
                        let hash = utterance_hash(&text);
                        turn.last_partial_text = Some(text.clone());

                        // Check whether an existing speculative candidate must be discarded due to revision.
                        let mut duplicate = false;
                        if let Some(existing) = turn.candidate.as_ref() {
                            if existing.utterance_hash == hash {
                                duplicate = true;
                            }
                        }
                        if duplicate {
                            continue;
                        }

                        if let Some(old_candidate) = turn.candidate.take() {
                            let new_gen = advance_generation(&current_gen);
                            let report = old_candidate
                                .discard_candidate("asr_partial_revision")
                                .await;
                            turn.generation = new_gen;
                            turn.barge_in_revisions = turn.barge_in_revisions.saturating_add(1);
                            turn.cancel_cleanup_us = turn
                                .cancel_cleanup_us
                                .saturating_add(report.cancel_cleanup_us);
                            ctx.metrics
                                .total_discard_candidates
                                .fetch_add(1, Ordering::Relaxed);
                            if !send_event(
                                &egress_tx,
                                new_gen,
                                false,
                                &ServerEvent::DiscardCandidate {
                                    turn_id,
                                    generation: new_gen,
                                    stale_generation: report.stale_generation,
                                    reason: report.reason,
                                    cancel_cleanup_us: report.cancel_cleanup_us,
                                },
                            )
                            .await
                            {
                                break;
                            }
                        }

                        // Trigger speculative pre-search whenever partial stabilizes or meets confidence gate.
                        if stable || confidence >= 0.65 || revision >= 1 {
                            let cand_gen = turn.generation;
                            let (cancel_tx, mut cancel_rx) = watch::channel(false);

                            if let Some(cached) = ctx.cache.get(hash) {
                                let prepare_started = Instant::now();
                                let reused = Arc::new(SpeculativePayload {
                                    utterance_hash: cached.utterance_hash,
                                    canonical_text: cached.canonical_text.clone(),
                                    response_text: cached.response_text.clone(),
                                    audio_chunks: cached.audio_chunks.clone(),
                                    from_cache: true,
                                });
                                let prepare_us = prepare_started.elapsed().as_micros() as u64;
                                turn.candidate = Some(SpeculativeCandidate {
                                    turn_id,
                                    generation: cand_gen,
                                    utterance_hash: hash,
                                    cancel_tx,
                                    ready: Some(reused),
                                    result_rx: None,
                                    worker: None,
                                });
                                let _ = send_event(
                                    &egress_tx,
                                    cand_gen,
                                    true,
                                    &ServerEvent::SpeculativePrepared {
                                        turn_id,
                                        generation: cand_gen,
                                        utterance_hash: hash,
                                        cache_hit: true,
                                        prepare_us,
                                    },
                                )
                                .await;
                            } else {
                                let (res_tx, res_rx) = oneshot::channel();
                                let task_guard = ctx.metrics.track_task();
                                let pipeline = Arc::clone(&ctx.pipeline);
                                let cache = Arc::clone(&ctx.cache);
                                let gen_ref = Arc::clone(&current_gen);
                                let egress_clone = egress_tx.clone();
                                let text_owned = text.clone();

                                let worker = tokio::spawn(async move {
                                    let _guard = task_guard;
                                    let started = Instant::now();
                                    let prepared = tokio::select! {
                                        biased;
                                        _ = cancel_rx.changed() => return,
                                        payload = pipeline.prewarm_speculative(turn_id, cand_gen, text_owned) => payload,
                                    };
                                    if *cancel_rx.borrow()
                                        || gen_ref.load(Ordering::Acquire) != cand_gen
                                    {
                                        return;
                                    }
                                    let stored = cache.insert(prepared);
                                    let prepare_us = started.elapsed().as_micros() as u64;
                                    if res_tx.send(stored).is_ok() {
                                        let _ = send_event(
                                            &egress_clone,
                                            cand_gen,
                                            true,
                                            &ServerEvent::SpeculativePrepared {
                                                turn_id,
                                                generation: cand_gen,
                                                utterance_hash: hash,
                                                cache_hit: false,
                                                prepare_us,
                                            },
                                        )
                                        .await;
                                    }
                                });

                                turn.candidate = Some(SpeculativeCandidate {
                                    turn_id,
                                    generation: cand_gen,
                                    utterance_hash: hash,
                                    cancel_tx,
                                    ready: None,
                                    result_rx: Some(res_rx),
                                    worker: Some(worker),
                                });
                            }
                        }
                    }

                    ClientControl::BargeIn {
                        turn_id, reason, ..
                    } => {
                        let should_cancel = active_turn
                            .as_ref()
                            .is_some_and(|t| turn_id == 0 || t.turn_id == turn_id);
                        if should_cancel {
                            let prev = active_turn.take().unwrap();
                            let prev_id = prev.turn_id;
                            let cancel_reason = if reason.is_empty() {
                                "client_barge_in".to_string()
                            } else {
                                reason
                            };
                            let (stale_gen, new_gen, cancel_cleanup_us) =
                                retire_active_turn(prev, &current_gen, &cancel_reason).await;
                            ctx.metrics.total_barge_ins.fetch_add(1, Ordering::Relaxed);
                            ctx.metrics
                                .total_discard_candidates
                                .fetch_add(1, Ordering::Relaxed);
                            if !send_event(
                                &egress_tx,
                                new_gen,
                                false,
                                &ServerEvent::TurnCancelled {
                                    turn_id: prev_id,
                                    generation: new_gen,
                                    stale_generation: stale_gen,
                                    reason: cancel_reason,
                                    cancel_cleanup_us,
                                },
                            )
                            .await
                            {
                                break;
                            }
                        }
                    }

                    ClientControl::TurnEnd {
                        turn_id,
                        final_text,
                        ..
                    } => {
                        let Some(turn) = active_turn.as_mut() else {
                            continue;
                        };
                        if turn.turn_id != turn_id || turn.finalized {
                            continue;
                        }
                        turn.finalized = true;
                        let end_received_at = Instant::now();

                        let resolved_text = final_text
                            .or_else(|| turn.last_partial_text.clone())
                            .unwrap_or_else(|| format!("turn-{turn_id}"));
                        let final_hash = utterance_hash(&resolved_text);

                        // Decide whether active speculative candidate matches final transcript.
                        let mut matching_candidate: Option<SpeculativeCandidate> = None;
                        if let Some(cand) = turn.candidate.take() {
                            if cand.utterance_hash == final_hash
                                && cand.generation == turn.generation
                            {
                                matching_candidate = Some(cand);
                            } else {
                                let new_gen = advance_generation(&current_gen);
                                let report = cand
                                    .discard_candidate("final_transcript_mismatch")
                                    .await;
                                turn.generation = new_gen;
                                turn.barge_in_revisions =
                                    turn.barge_in_revisions.saturating_add(1);
                                turn.cancel_cleanup_us = turn
                                    .cancel_cleanup_us
                                    .saturating_add(report.cancel_cleanup_us);
                                ctx.metrics
                                    .total_discard_candidates
                                    .fetch_add(1, Ordering::Relaxed);
                                if !send_event(
                                    &egress_tx,
                                    new_gen,
                                    false,
                                    &ServerEvent::DiscardCandidate {
                                        turn_id,
                                        generation: new_gen,
                                        stale_generation: report.stale_generation,
                                        reason: report.reason,
                                        cancel_cleanup_us: report.cancel_cleanup_us,
                                    },
                                )
                                .await
                                {
                                    break;
                                }
                            }
                        }

                        // Spawn asynchronous synthesis & egress worker so the reader remains
                        // full-duplex responsive to mid-playback BargeIn or superseding TurnStart.
                        let turn_gen = turn.generation;
                        let permit = turn.permit.take();
                        let (cancel_tx, mut cancel_rx) = watch::channel(false);
                        let completed_flag = Arc::clone(&turn.completed);
                        let ws_ingress_us = turn.ws_ingress_us;
                        let semaphore_wait_us = turn.semaphore_wait_us;
                        let cancel_cleanup_us = turn.cancel_cleanup_us;
                        let barge_in_revisions = turn.barge_in_revisions;
                        let pcm_ingress_bytes = turn.vad.total_bytes;
                        let voiced_frames = turn.vad.voiced_frames;
                        let turn_started_at = turn.started_at;

                        let pipeline = Arc::clone(&ctx.pipeline);
                        let cache = Arc::clone(&ctx.cache);
                        let metrics = Arc::clone(&ctx.metrics);
                        let gen_ref = Arc::clone(&current_gen);
                        let egress_clone = egress_tx.clone();
                        let task_guard = ctx.metrics.track_task();

                        let worker = tokio::spawn(async move {
                            let _guard = task_guard;
                            let _permit = permit;

                            let (payload, speculative_hit, cache_reused) =
                                if let Some(mut cand) = matching_candidate {
                                    // Poll immediately first; if still pre-warming, await cancellably.
                                    let ready_now = cand.poll_ready();
                                    let maybe_payload = if let Some(p) = ready_now {
                                        if let Some(w) = cand.worker.take() {
                                            let _ = w.await;
                                        }
                                        Some(p)
                                    } else {
                                        let maybe_payload = {
                                            let res = tokio::select! {
                                                biased;
                                                _ = cancel_rx.changed() => None,
                                                res = cand.await_ready() => Some(res),
                                            };
                                            match res {
                                                None => {
                                                    let _ = cand.discard_candidate("turn_cancelled_awaiting_spec").await;
                                                    return;
                                                }
                                                Some(p) => p,
                                            }
                                        };
                                        maybe_payload
                                    };

                                    if let Some(p) = maybe_payload {
                                        let commit_delay =
                                            pipeline.speculative_commit_delay(turn_id, turn_gen);
                                        if !commit_delay.is_zero() {
                                            tokio::select! {
                                                biased;
                                                _ = cancel_rx.changed() => return,
                                                _ = tokio::time::sleep(commit_delay) => {}
                                            }
                                        }
                                        let reused = p.from_cache;
                                        (p, true, reused)
                                    } else {
                                        let cold = tokio::select! {
                                            biased;
                                            _ = cancel_rx.changed() => return,
                                            p = pipeline.synthesize_cold(turn_id, turn_gen, resolved_text.clone()) => p,
                                        };
                                        let stored = cache.insert(cold);
                                        (stored, false, false)
                                    }
                                } else if let Some(cached) = cache.get(final_hash) {
                                    let commit_delay =
                                        pipeline.speculative_commit_delay(turn_id, turn_gen);
                                    if !commit_delay.is_zero() {
                                        tokio::select! {
                                            biased;
                                            _ = cancel_rx.changed() => return,
                                            _ = tokio::time::sleep(commit_delay) => {}
                                        }
                                    }
                                    (cached, true, true)
                                } else {
                                    let cold = tokio::select! {
                                        biased;
                                        _ = cancel_rx.changed() => return,
                                        p = pipeline.synthesize_cold(turn_id, turn_gen, resolved_text.clone()) => p,
                                    };
                                    let stored = cache.insert(cold);
                                    (stored, false, false)
                                };

                            if *cancel_rx.borrow() || gen_ref.load(Ordering::Acquire) != turn_gen {
                                return;
                            }

                            let ttfa_us = end_received_at.elapsed().as_micros() as u64;
                            if !send_event(
                                &egress_clone,
                                turn_gen,
                                true,
                                &ServerEvent::AudioCommit {
                                    turn_id,
                                    generation: turn_gen,
                                    speculative_hit,
                                    cache_reused,
                                    ttfa_us,
                                },
                            )
                            .await
                            {
                                return;
                            }

                            let pacing = pipeline.chunk_pacing_delay();
                            let mut emitted_bytes = 0usize;
                            let mut emitted_chunks = 0u32;

                            for (idx, chunk) in payload.audio_chunks.iter().enumerate() {
                                if *cancel_rx.borrow()
                                    || gen_ref.load(Ordering::Acquire) != turn_gen
                                {
                                    return;
                                }
                                let frame = encode_pcm_egress(turn_id, turn_gen, idx as u32, chunk);
                                emitted_bytes += chunk.len();
                                emitted_chunks += 1;

                                if egress_clone
                                    .send(EgressBatch {
                                        generation: turn_gen,
                                        gated_by_generation: true,
                                        frames: vec![Message::Binary(frame.into())],
                                    })
                                    .await
                                    .is_err()
                                {
                                    return;
                                }

                                if !pacing.is_zero() && idx + 1 < payload.audio_chunks.len() {
                                    tokio::select! {
                                        biased;
                                        _ = cancel_rx.changed() => return,
                                        _ = tokio::time::sleep(pacing) => {}
                                    }
                                }
                            }

                            if *cancel_rx.borrow() || gen_ref.load(Ordering::Acquire) != turn_gen {
                                return;
                            }

                            let total_turn_us = turn_started_at.elapsed().as_micros() as u64;
                            metrics
                                .total_turns_completed
                                .fetch_add(1, Ordering::Relaxed);
                            if speculative_hit {
                                metrics
                                    .total_speculative_hits
                                    .fetch_add(1, Ordering::Relaxed);
                                if cache_reused {
                                    metrics.total_cache_reuses.fetch_add(1, Ordering::Relaxed);
                                }
                            } else {
                                metrics.total_cold_turns.fetch_add(1, Ordering::Relaxed);
                            }

                            completed_flag.store(true, Ordering::Release);
                            let _ = send_event(
                                &egress_clone,
                                turn_gen,
                                true,
                                &ServerEvent::TurnComplete {
                                    turn_id,
                                    generation: turn_gen,
                                    audio_bytes: emitted_bytes,
                                    audio_chunks: emitted_chunks,
                                    stage_metrics: TurnStageMetrics {
                                        ws_ingress_us,
                                        semaphore_wait_us,
                                        cancel_cleanup_us,
                                        ttfa_us,
                                        total_turn_us,
                                        speculative_hit,
                                        cache_reused,
                                        barge_in_revisions,
                                        pcm_ingress_bytes,
                                        voiced_frames,
                                    },
                                },
                            )
                            .await;
                        });

                        turn.synth_cancel_tx = Some(cancel_tx);
                        turn.synth_worker = Some(worker);
                    }
                }
            }

            Message::Binary(bytes) => {
                match decode_pcm_ingress(&bytes) {
                    Ok(frame) => {
                        if let Some(turn) = active_turn.as_mut() {
                            if turn.turn_id == frame.turn_id && !turn.finalized {
                                if let Err(err) = turn.vad.ingest(frame.pcm) {
                                    let gen = current_gen.load(Ordering::Acquire);
                                    let _ = send_event(
                                        &egress_tx,
                                        gen,
                                        false,
                                        &ServerEvent::Error {
                                            turn_id: Some(frame.turn_id),
                                            code: err.to_string(),
                                            detail: "PCM ingress rejected".to_string(),
                                        },
                                    )
                                    .await;
                                }
                            }
                        }
                    }
                    Err(err) => {
                        let gen = current_gen.load(Ordering::Acquire);
                        let _ = send_event(
                            &egress_tx,
                            gen,
                            false,
                            &ServerEvent::Error {
                                turn_id: None,
                                code: err.to_string(),
                                detail: "Malformed binary PCM frame".to_string(),
                            },
                        )
                        .await;
                    }
                }
            }

            Message::Ping(payload) => {
                let gen = current_gen.load(Ordering::Acquire);
                let _ = egress_tx
                    .send(EgressBatch {
                        generation: gen,
                        gated_by_generation: false,
                        frames: vec![Message::Pong(payload)],
                    })
                    .await;
            }
            Message::Pong(_) => {}
            Message::Close(_) => break,
            Message::Frame(_) => {}
        }
    }

    // Deterministic disconnect cleanup: abort any active turn/candidate, drop permits,
    // close egress channel, and await writer task so zero tasks or permits can leak.
    if let Some(prev) = active_turn.take() {
        let _ = retire_active_turn(prev, &current_gen, "client_disconnect").await;
    }
    drop(egress_tx);
    let _ = writer_handle.await;

    ctx.metrics.active_sessions.fetch_sub(1, Ordering::AcqRel);
}
