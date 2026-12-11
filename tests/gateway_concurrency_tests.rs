use duplex_voice_gateway::metrics::LatencySummary;
use duplex_voice_gateway::protocol::{
    compute_pcm_rms, decode_pcm_egress, decode_pcm_ingress, encode_pcm_egress, encode_pcm_ingress,
    ClientControl, ServerEvent, VadState,
};
use duplex_voice_gateway::speculative::{
    normalize_utterance, utterance_hash, SpeculativeCache, SpeculativePayload,
};
use duplex_voice_gateway::upstream::PipelineConfig;
use duplex_voice_gateway::{GatewayConfig, GatewayServer};
use futures_util::{SinkExt, StreamExt};
use std::time::{Duration, Instant};
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;

type WsSink = futures_util::stream::SplitSink<
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>,
    Message,
>;
type WsStream = futures_util::stream::SplitStream<
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>,
>;

fn voiced_pcm_640() -> Vec<u8> {
    let mut pcm = vec![0u8; 640];
    for (i, sample) in pcm.as_chunks_mut::<2>().0.iter_mut().enumerate() {
        let val = (((i % 16) as i16) - 8) * 350;
        let b = val.to_le_bytes();
        sample[0] = b[0];
        sample[1] = b[1];
    }
    pcm
}

fn silent_pcm_640() -> Vec<u8> {
    vec![0u8; 640]
}

async fn send_ctrl(sink: &mut WsSink, ctrl: &ClientControl) {
    let json = serde_json::to_string(ctrl).unwrap();
    sink.send(Message::Text(json.into())).await.unwrap();
}

async fn recv_event(stream: &mut WsStream) -> Result<ServerEvent, (u64, u64, u32, usize)> {
    let msg = tokio::time::timeout(Duration::from_secs(5), stream.next())
        .await
        .expect("timed out waiting for websocket message")
        .expect("websocket stream ended unexpectedly")
        .expect("websocket read error");
    match msg {
        Message::Text(txt) => Ok(serde_json::from_str(&txt).expect("valid ServerEvent JSON")),
        Message::Binary(bin) => {
            let f = decode_pcm_egress(&bin).expect("valid egress PCM frame");
            Err((f.turn_id, f.generation, f.seq, f.pcm.len()))
        }
        other => panic!("unexpected ws message: {other:?}"),
    }
}

async fn wait_for_zero_leaks(server: &GatewayServer) {
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        let sessions = server
            .metrics()
            .active_sessions
            .load(std::sync::atomic::Ordering::Acquire);
        let tasks = server.metrics().active_tasks();
        let adm = server.admission().snapshot();
        if sessions == 0 && tasks == 0 && adm.active_turns == 0 && adm.waiting_turns == 0 {
            return;
        }
        if Instant::now() >= deadline {
            panic!(
                "leak detected after teardown: sessions={sessions}, active_tasks={tasks}, active_turns={}, waiting_turns={}",
                adm.active_turns, adm.waiting_turns
            );
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[test]
fn test_pcm_ingress_egress_codec_and_vad() {
    let voiced = voiced_pcm_640();
    let silent = silent_pcm_640();
    assert!(compute_pcm_rms(&voiced) > 500);
    assert_eq!(compute_pcm_rms(&silent), 0);

    let encoded_in = encode_pcm_ingress(42, 7, &voiced);
    let decoded_in = decode_pcm_ingress(&encoded_in).unwrap();
    assert_eq!(decoded_in.turn_id, 42);
    assert_eq!(decoded_in.seq, 7);
    assert_eq!(decoded_in.pcm, voiced.as_slice());

    // Odd-byte unaligned PCM must be rejected.
    let bad = encode_pcm_ingress(1, 0, &[1u8, 2, 3]);
    assert!(decode_pcm_ingress(&bad).is_err());

    let encoded_out = encode_pcm_egress(42, 99, 3, &voiced);
    let decoded_out = decode_pcm_egress(&encoded_out).unwrap();
    assert_eq!(decoded_out.turn_id, 42);
    assert_eq!(decoded_out.generation, 99);
    assert_eq!(decoded_out.seq, 3);
    assert_eq!(decoded_out.pcm.len(), 640);

    let mut vad = VadState::default();
    assert!(vad.ingest(&voiced).unwrap());
    assert!(!vad.ingest(&silent).unwrap());
    assert_eq!(vad.voiced_frames, 1);
    assert_eq!(vad.quiet_frames, 1);
    assert_eq!(vad.total_bytes, 1280);
}

#[test]
fn test_speculative_cache_bounded_eviction_and_normalization() {
    assert_eq!(
        normalize_utterance("  Check   LATENCY Budget?! "),
        "check latency budget"
    );
    assert_eq!(
        utterance_hash("Check latency budget?"),
        utterance_hash("  check   LATENCY budget! ")
    );

    let cache = SpeculativeCache::new(3);
    for i in 0..5u64 {
        let txt = format!("utterance-{i}");
        let h = utterance_hash(&txt);
        cache.insert(SpeculativePayload {
            utterance_hash: h,
            canonical_text: txt,
            response_text: format!("resp-{i}"),
            audio_chunks: vec![vec![0u8; 64]],
            from_cache: false,
        });
    }
    // Capacity is strictly bounded at 3; oldest entries 0 & 1 were evicted.
    assert_eq!(cache.len(), 3);
    assert!(cache.get(utterance_hash("utterance-0")).is_none());
    assert!(cache.get(utterance_hash("utterance-1")).is_none());
    assert!(cache.get(utterance_hash("utterance-2")).is_some());
    assert!(cache.get(utterance_hash("utterance-4")).is_some());
}

#[test]
fn test_latency_summary_exact_percentiles() {
    let samples: Vec<u64> = (1..=100).collect();
    let summary = LatencySummary::from_samples(&samples);
    assert_eq!(summary.count, 100);
    assert_eq!(summary.min_us, 1);
    assert_eq!(summary.max_us, 100);
    assert!(summary.p50_us == 50 || summary.p50_us == 51);
    assert!(summary.p95_us >= 95);
    assert!(summary.p99_us >= 99);
    assert!((summary.mean_us - 50.5).abs() < 1e-6);
}

#[tokio::test]
async fn test_normal_cold_turn_full_duplex_audio_stream() {
    let server = GatewayServer::bind(GatewayConfig {
        pipeline: PipelineConfig::fast_for_tests(),
        ..Default::default()
    })
    .await
    .unwrap();

    let (ws, _) = connect_async(server.ws_url()).await.unwrap();
    let (mut sink, mut stream) = ws.split();

    send_ctrl(
        &mut sink,
        &ClientControl::TurnStart {
            turn_id: 1,
            client_ts_us: 0,
            hint: None,
        },
    )
    .await;

    let turn_gen = match recv_event(&mut stream).await.unwrap() {
        ServerEvent::TurnAccepted {
            turn_id,
            generation,
            ..
        } => {
            assert_eq!(turn_id, 1);
            assert!(generation >= 1);
            generation
        }
        other => panic!("expected TurnAccepted, got {other:?}"),
    };

    // Send 2 binary PCM frames.
    for seq in 0..2u32 {
        sink.send(Message::Binary(
            encode_pcm_ingress(1, seq, &voiced_pcm_640()).into(),
        ))
        .await
        .unwrap();
    }

    send_ctrl(
        &mut sink,
        &ClientControl::TurnEnd {
            turn_id: 1,
            final_text: Some("cold unique prompt".to_string()),
            client_ts_us: 0,
        },
    )
    .await;

    let mut saw_commit = false;
    let mut audio_chunks = 0u32;
    let mut saw_complete = false;
    while !saw_complete {
        match recv_event(&mut stream).await {
            Ok(ServerEvent::AudioCommit {
                turn_id,
                generation,
                speculative_hit,
                ..
            }) => {
                assert_eq!(turn_id, 1);
                assert_eq!(generation, turn_gen);
                assert!(!speculative_hit);
                saw_commit = true;
            }
            Err((tid, gen, seq, len)) => {
                assert_eq!(tid, 1);
                assert_eq!(gen, turn_gen);
                assert_eq!(seq, audio_chunks);
                assert_eq!(len, 640);
                audio_chunks += 1;
            }
            Ok(ServerEvent::TurnComplete {
                turn_id,
                generation,
                stage_metrics,
                ..
            }) => {
                assert_eq!(turn_id, 1);
                assert_eq!(generation, turn_gen);
                assert!(!stage_metrics.speculative_hit);
                assert_eq!(stage_metrics.voiced_frames, 2);
                assert_eq!(stage_metrics.pcm_ingress_bytes, 1280);
                assert!(stage_metrics.ttfa_us >= 20_000);
                saw_complete = true;
            }
            other => panic!("unexpected event: {other:?}"),
        }
    }
    assert!(saw_commit);
    assert_eq!(audio_chunks, 4);

    let _ = sink.send(Message::Close(None)).await;
    drop(sink);
    drop(stream);
    wait_for_zero_leaks(&server).await;
    server.shutdown().await;
}

#[tokio::test]
async fn test_speculative_prewarm_hit_beats_cold_turn_latency() {
    let cfg = GatewayConfig {
        pipeline: PipelineConfig {
            spec_prewarm_min_ms: 5,
            spec_prewarm_max_ms: 8,
            spec_commit_min_us: 200,
            spec_commit_max_us: 500,
            cold_ttfa_min_ms: 60,
            cold_ttfa_max_ms: 80,
            audio_chunks_per_turn: 3,
            audio_chunk_bytes: 640,
            chunk_pacing_ms: 2,
        },
        ..Default::default()
    };
    let server = GatewayServer::bind(cfg).await.unwrap();
    let (ws, _) = connect_async(server.ws_url()).await.unwrap();
    let (mut sink, mut stream) = ws.split();

    // Turn 1: Speculative pre-warmed utterance.
    send_ctrl(
        &mut sink,
        &ClientControl::TurnStart {
            turn_id: 1,
            client_ts_us: 0,
            hint: None,
        },
    )
    .await;
    let _ = recv_event(&mut stream).await.unwrap();

    send_ctrl(
        &mut sink,
        &ClientControl::AsrPartial {
            turn_id: 1,
            revision: 1,
            text: "open status dashboard".to_string(),
            stable: true,
            confidence: 0.95,
        },
    )
    .await;

    // Wait for SpeculativePrepared to arrive while speaker finishes.
    match recv_event(&mut stream).await.unwrap() {
        ServerEvent::SpeculativePrepared {
            turn_id: 1,
            cache_hit: false,
            ..
        } => {}
        other => panic!("expected SpeculativePrepared, got {other:?}"),
    }

    send_ctrl(
        &mut sink,
        &ClientControl::TurnEnd {
            turn_id: 1,
            final_text: Some("Open status dashboard!".to_string()),
            client_ts_us: 0,
        },
    )
    .await;

    let spec_ttfa_us = loop {
        if let Ok(ServerEvent::TurnComplete { stage_metrics, .. }) = recv_event(&mut stream).await {
            assert!(stage_metrics.speculative_hit);
            break stage_metrics.ttfa_us;
        }
    };

    // Turn 2: Cold turn baseline.
    send_ctrl(
        &mut sink,
        &ClientControl::TurnStart {
            turn_id: 2,
            client_ts_us: 0,
            hint: None,
        },
    )
    .await;
    let _ = recv_event(&mut stream).await.unwrap();

    send_ctrl(
        &mut sink,
        &ClientControl::TurnEnd {
            turn_id: 2,
            final_text: Some("totally novel cold utterance".to_string()),
            client_ts_us: 0,
        },
    )
    .await;

    let cold_ttfa_us = loop {
        if let Ok(ServerEvent::TurnComplete { stage_metrics, .. }) = recv_event(&mut stream).await {
            assert!(!stage_metrics.speculative_hit);
            break stage_metrics.ttfa_us;
        }
    };

    assert!(
        spec_ttfa_us < cold_ttfa_us / 4,
        "expected speculative TTFA ({spec_ttfa_us}us) to be far faster than cold ({cold_ttfa_us}us)"
    );

    let _ = sink.send(Message::Close(None)).await;
    drop(sink);
    drop(stream);
    wait_for_zero_leaks(&server).await;
    server.shutdown().await;
}

#[tokio::test]
async fn test_speculative_cache_cross_session_reuse() {
    let server = GatewayServer::bind(GatewayConfig {
        pipeline: PipelineConfig::fast_for_tests(),
        ..Default::default()
    })
    .await
    .unwrap();

    // Session A populates cache.
    {
        let (ws, _) = connect_async(server.ws_url()).await.unwrap();
        let (mut sink, mut stream) = ws.split();
        send_ctrl(
            &mut sink,
            &ClientControl::TurnStart {
                turn_id: 1,
                client_ts_us: 0,
                hint: None,
            },
        )
        .await;
        let _ = recv_event(&mut stream).await.unwrap();
        send_ctrl(
            &mut sink,
            &ClientControl::TurnEnd {
                turn_id: 1,
                final_text: Some("Check active cluster load?".to_string()),
                client_ts_us: 0,
            },
        )
        .await;
        loop {
            if let Ok(ServerEvent::TurnComplete { .. }) = recv_event(&mut stream).await {
                break;
            }
        }
        let _ = sink.send(Message::Close(None)).await;
    }

    // Session B reuses cached speculative entry despite case/punctuation differences.
    {
        let (ws, _) = connect_async(server.ws_url()).await.unwrap();
        let (mut sink, mut stream) = ws.split();
        send_ctrl(
            &mut sink,
            &ClientControl::TurnStart {
                turn_id: 1,
                client_ts_us: 0,
                hint: None,
            },
        )
        .await;
        let _ = recv_event(&mut stream).await.unwrap();
        send_ctrl(
            &mut sink,
            &ClientControl::AsrPartial {
                turn_id: 1,
                revision: 1,
                text: "  check   ACTIVE cluster load! ".to_string(),
                stable: true,
                confidence: 0.9,
            },
        )
        .await;

        match recv_event(&mut stream).await.unwrap() {
            ServerEvent::SpeculativePrepared { cache_hit, .. } => assert!(cache_hit),
            other => panic!("expected cached SpeculativePrepared, got {other:?}"),
        }

        send_ctrl(
            &mut sink,
            &ClientControl::TurnEnd {
                turn_id: 1,
                final_text: Some("check active cluster load".to_string()),
                client_ts_us: 0,
            },
        )
        .await;
        loop {
            if let Ok(ServerEvent::TurnComplete { stage_metrics, .. }) =
                recv_event(&mut stream).await
            {
                assert!(stage_metrics.speculative_hit);
                assert!(stage_metrics.cache_reused);
                break;
            }
        }
        let _ = sink.send(Message::Close(None)).await;
    }

    assert!(
        server
            .metrics()
            .total_cache_reuses
            .load(std::sync::atomic::Ordering::Relaxed)
            >= 1
    );
    wait_for_zero_leaks(&server).await;
    server.shutdown().await;
}

#[tokio::test]
async fn test_mid_utterance_asr_revision_discards_stale_candidate() {
    let cfg = GatewayConfig {
        pipeline: PipelineConfig {
            spec_prewarm_min_ms: 120,
            spec_prewarm_max_ms: 160,
            ..PipelineConfig::fast_for_tests()
        },
        ..Default::default()
    };
    let server = GatewayServer::bind(cfg).await.unwrap();
    let (ws, _) = connect_async(server.ws_url()).await.unwrap();
    let (mut sink, mut stream) = ws.split();

    send_ctrl(
        &mut sink,
        &ClientControl::TurnStart {
            turn_id: 10,
            client_ts_us: 0,
            hint: None,
        },
    )
    .await;
    let initial_gen = match recv_event(&mut stream).await.unwrap() {
        ServerEvent::TurnAccepted { generation, .. } => generation,
        other => panic!("expected TurnAccepted, got {other:?}"),
    };

    // Start first speculative candidate.
    send_ctrl(
        &mut sink,
        &ClientControl::AsrPartial {
            turn_id: 10,
            revision: 1,
            text: "draft query alpha".to_string(),
            stable: true,
            confidence: 0.80,
        },
    )
    .await;

    // Revise mid-flight while first prewarm is still running.
    tokio::time::sleep(Duration::from_millis(10)).await;
    send_ctrl(
        &mut sink,
        &ClientControl::AsrPartial {
            turn_id: 10,
            revision: 2,
            text: "revised query beta".to_string(),
            stable: true,
            confidence: 0.95,
        },
    )
    .await;

    let revised_gen = loop {
        match recv_event(&mut stream).await.unwrap() {
            ServerEvent::DiscardCandidate {
                turn_id,
                generation,
                stale_generation,
                reason,
                ..
            } => {
                assert_eq!(turn_id, 10);
                assert_eq!(stale_generation, initial_gen);
                assert!(generation > stale_generation);
                assert_eq!(reason, "asr_partial_revision");
                break generation;
            }
            ServerEvent::SpeculativePrepared { generation, .. } if generation == initial_gen => {
                // Only valid if completed before server processed revision.
            }
            other => panic!("expected DiscardCandidate, got {other:?}"),
        }
    };

    send_ctrl(
        &mut sink,
        &ClientControl::TurnEnd {
            turn_id: 10,
            final_text: Some("revised query beta".to_string()),
            client_ts_us: 0,
        },
    )
    .await;

    // Verify ZERO events or binary frames carry `initial_gen`.
    loop {
        match recv_event(&mut stream).await {
            Ok(ServerEvent::SpeculativePrepared { generation, .. })
            | Ok(ServerEvent::AudioCommit { generation, .. }) => {
                assert_eq!(generation, revised_gen);
            }
            Err((_tid, generation, _seq, _len)) => {
                assert_eq!(generation, revised_gen);
            }
            Ok(ServerEvent::TurnComplete {
                generation,
                stage_metrics,
                ..
            }) => {
                assert_eq!(generation, revised_gen);
                assert_eq!(stage_metrics.barge_in_revisions, 1);
                assert!(stage_metrics.speculative_hit);
                break;
            }
            other => panic!("unexpected event after revision: {other:?}"),
        }
    }

    let _ = sink.send(Message::Close(None)).await;
    drop(sink);
    drop(stream);
    wait_for_zero_leaks(&server).await;
    server.shutdown().await;
}

#[tokio::test]
async fn test_final_transcript_mismatch_discards_candidate_and_runs_cold() {
    let server = GatewayServer::bind(GatewayConfig {
        pipeline: PipelineConfig::fast_for_tests(),
        ..Default::default()
    })
    .await
    .unwrap();
    let (ws, _) = connect_async(server.ws_url()).await.unwrap();
    let (mut sink, mut stream) = ws.split();

    send_ctrl(
        &mut sink,
        &ClientControl::TurnStart {
            turn_id: 1,
            client_ts_us: 0,
            hint: None,
        },
    )
    .await;
    let initial_gen = match recv_event(&mut stream).await.unwrap() {
        ServerEvent::TurnAccepted { generation, .. } => generation,
        other => panic!("unexpected {other:?}"),
    };

    send_ctrl(
        &mut sink,
        &ClientControl::AsrPartial {
            turn_id: 1,
            revision: 1,
            text: "turn on lights".to_string(),
            stable: true,
            confidence: 0.85,
        },
    )
    .await;
    let _ = recv_event(&mut stream).await.unwrap(); // SpeculativePrepared

    // Final transcript diverges completely.
    send_ctrl(
        &mut sink,
        &ClientControl::TurnEnd {
            turn_id: 1,
            final_text: Some("play acoustic diagnostics instead".to_string()),
            client_ts_us: 0,
        },
    )
    .await;

    let mut saw_discard = false;
    let mut new_gen = initial_gen;
    loop {
        match recv_event(&mut stream).await {
            Ok(ServerEvent::DiscardCandidate {
                generation,
                stale_generation,
                reason,
                ..
            }) => {
                assert_eq!(stale_generation, initial_gen);
                assert!(generation > initial_gen);
                assert_eq!(reason, "final_transcript_mismatch");
                new_gen = generation;
                saw_discard = true;
            }
            Ok(ServerEvent::AudioCommit {
                generation,
                speculative_hit,
                ..
            }) => {
                assert!(saw_discard);
                assert_eq!(generation, new_gen);
                assert!(!speculative_hit);
            }
            Err((_tid, gen, _, _)) => assert_eq!(gen, new_gen),
            Ok(ServerEvent::TurnComplete {
                generation,
                stage_metrics,
                ..
            }) => {
                assert_eq!(generation, new_gen);
                assert!(!stage_metrics.speculative_hit);
                assert_eq!(stage_metrics.barge_in_revisions, 1);
                break;
            }
            other => panic!("unexpected {other:?}"),
        }
    }
    assert!(saw_discard);

    let _ = sink.send(Message::Close(None)).await;
    drop(sink);
    drop(stream);
    wait_for_zero_leaks(&server).await;
    server.shutdown().await;
}

#[tokio::test]
async fn test_mid_playback_barge_in_drops_stale_egress_zero_overwrite() {
    let server = GatewayServer::bind(GatewayConfig {
        pipeline: PipelineConfig::slow_streaming_for_barge_in_test(),
        ..Default::default()
    })
    .await
    .unwrap();
    let (ws, _) = connect_async(server.ws_url()).await.unwrap();
    let (mut sink, mut stream) = ws.split();

    send_ctrl(
        &mut sink,
        &ClientControl::TurnStart {
            turn_id: 1,
            client_ts_us: 0,
            hint: None,
        },
    )
    .await;
    let gen1 = match recv_event(&mut stream).await.unwrap() {
        ServerEvent::TurnAccepted { generation, .. } => generation,
        other => panic!("unexpected {other:?}"),
    };

    send_ctrl(
        &mut sink,
        &ClientControl::TurnEnd {
            turn_id: 1,
            final_text: Some("long response to interrupt".to_string()),
            client_ts_us: 0,
        },
    )
    .await;

    // Wait for AudioCommit and 1st binary chunk, then trigger mid-playback BargeIn!
    let mut received_chunks_before_barge = 0u32;
    loop {
        match recv_event(&mut stream).await {
            Ok(ServerEvent::AudioCommit { generation, .. }) => assert_eq!(generation, gen1),
            Err((1, gen, _, _)) => {
                assert_eq!(gen, gen1);
                received_chunks_before_barge += 1;
                if received_chunks_before_barge >= 1 {
                    break;
                }
            }
            other => panic!("unexpected {other:?}"),
        }
    }

    send_ctrl(
        &mut sink,
        &ClientControl::BargeIn {
            turn_id: 1,
            reason: "user_spoke_over_tts".to_string(),
            client_ts_us: 0,
        },
    )
    .await;

    let cancel_gen = loop {
        match recv_event(&mut stream).await {
            Ok(ServerEvent::TurnCancelled {
                turn_id: 1,
                generation,
                stale_generation,
                ..
            }) => {
                assert_eq!(stale_generation, gen1);
                assert!(generation > gen1);
                break generation;
            }
            Err((1, gen, _, _)) => {
                // In-flight wire chunks sent before server read BargeIn are valid.
                assert_eq!(gen, gen1);
            }
            other => panic!("unexpected before cancel: {other:?}"),
        }
    };

    // Immediately start Turn 2 and assert ZERO frames with generation <= gen1 arrive!
    send_ctrl(
        &mut sink,
        &ClientControl::TurnStart {
            turn_id: 2,
            client_ts_us: 0,
            hint: None,
        },
    )
    .await;
    let gen2 = match recv_event(&mut stream).await.unwrap() {
        ServerEvent::TurnAccepted {
            turn_id: 2,
            generation,
            ..
        } => {
            assert!(generation > cancel_gen);
            generation
        }
        other => panic!("expected TurnAccepted for turn 2, got {other:?}"),
    };

    send_ctrl(
        &mut sink,
        &ClientControl::TurnEnd {
            turn_id: 2,
            final_text: Some("short follow-up".to_string()),
            client_ts_us: 0,
        },
    )
    .await;

    loop {
        match recv_event(&mut stream).await {
            Ok(ServerEvent::AudioCommit {
                turn_id,
                generation,
                ..
            }) => {
                assert_eq!(turn_id, 2);
                assert_eq!(generation, gen2);
            }
            Err((tid, gen, _, _)) => {
                assert_eq!(tid, 2, "stale turn 1 audio leaked into turn 2!");
                assert_eq!(gen, gen2);
            }
            Ok(ServerEvent::TurnComplete {
                turn_id,
                generation,
                ..
            }) => {
                assert_eq!(turn_id, 2);
                assert_eq!(generation, gen2);
                break;
            }
            other => panic!("unexpected during turn 2: {other:?}"),
        }
    }

    let _ = sink.send(Message::Close(None)).await;
    drop(sink);
    drop(stream);
    wait_for_zero_leaks(&server).await;
    server.shutdown().await;
}

#[tokio::test]
async fn test_implicit_superseding_turn_start_retires_in_flight_turn() {
    let server = GatewayServer::bind(GatewayConfig {
        max_concurrent_turns: 1, // Forces turn 1's permit to be released before turn 2 can acquire!
        acquire_timeout: Duration::from_millis(300),
        pipeline: PipelineConfig::slow_streaming_for_barge_in_test(),
        ..Default::default()
    })
    .await
    .unwrap();
    let (ws, _) = connect_async(server.ws_url()).await.unwrap();
    let (mut sink, mut stream) = ws.split();

    send_ctrl(
        &mut sink,
        &ClientControl::TurnStart {
            turn_id: 1,
            client_ts_us: 0,
            hint: None,
        },
    )
    .await;
    let gen1 = match recv_event(&mut stream).await.unwrap() {
        ServerEvent::TurnAccepted { generation, .. } => generation,
        other => panic!("unexpected {other:?}"),
    };
    send_ctrl(
        &mut sink,
        &ClientControl::TurnEnd {
            turn_id: 1,
            final_text: Some("slow turn one".to_string()),
            client_ts_us: 0,
        },
    )
    .await;

    // Wait for AudioCommit so turn 1 is actively streaming while holding the only semaphore permit.
    loop {
        if let Ok(ServerEvent::AudioCommit { .. }) = recv_event(&mut stream).await {
            break;
        }
    }

    // Send TurnStart(2) without explicit BargeIn -> must retire turn 1, release permit, accept turn 2!
    send_ctrl(
        &mut sink,
        &ClientControl::TurnStart {
            turn_id: 2,
            client_ts_us: 0,
            hint: None,
        },
    )
    .await;

    let mut saw_cancel = false;
    let gen2 = loop {
        match recv_event(&mut stream).await {
            Ok(ServerEvent::TurnCancelled {
                turn_id: 1,
                stale_generation,
                reason,
                ..
            }) => {
                assert_eq!(stale_generation, gen1);
                assert_eq!(reason, "superseded_by_new_turn");
                saw_cancel = true;
            }
            Ok(ServerEvent::TurnAccepted {
                turn_id: 2,
                generation,
                ..
            }) => {
                assert!(saw_cancel);
                assert!(generation > gen1);
                break generation;
            }
            Err((1, gen, _, _)) => assert_eq!(gen, gen1),
            other => panic!("unexpected {other:?}"),
        }
    };
    assert!(gen2 > gen1);

    let _ = sink.send(Message::Close(None)).await;
    drop(sink);
    drop(stream);
    wait_for_zero_leaks(&server).await;
    server.shutdown().await;
}

#[tokio::test]
async fn test_500_rapid_barge_in_cancellations_zero_leak() {
    let cfg = GatewayConfig {
        max_concurrent_turns: 16,
        pipeline: PipelineConfig {
            spec_prewarm_min_ms: 15,
            spec_prewarm_max_ms: 40,
            cold_ttfa_min_ms: 15,
            cold_ttfa_max_ms: 30,
            audio_chunks_per_turn: 6,
            audio_chunk_bytes: 320,
            chunk_pacing_ms: 8,
            ..PipelineConfig::fast_for_tests()
        },
        ..Default::default()
    };
    let server = GatewayServer::bind(cfg).await.unwrap();

    // Run 5 concurrent clients x 100 rapid barge-in/revision cycles = 500 rapid cancellations!
    let mut tasks = Vec::new();
    for cid in 0..5usize {
        let url = server.ws_url();
        tasks.push(tokio::spawn(async move {
            let (ws, _) = connect_async(url).await.unwrap();
            let (mut sink, mut stream) = ws.split();
            let mut min_valid_gen = 0u64;
            let mut cancels_seen = 0usize;

            for i in 1..=100u64 {
                let tid = cid as u64 * 1000 + i;
                send_ctrl(
                    &mut sink,
                    &ClientControl::TurnStart {
                        turn_id: tid,
                        client_ts_us: 0,
                        hint: None,
                    },
                )
                .await;

                // Drain until TurnAccepted.
                loop {
                    match recv_event(&mut stream).await {
                        Ok(ServerEvent::TurnAccepted {
                            turn_id,
                            generation,
                            ..
                        }) if turn_id == tid => {
                            assert!(generation > min_valid_gen);
                            min_valid_gen = generation;
                            break;
                        }
                        Ok(ServerEvent::SpeculativePrepared { generation, .. })
                        | Ok(ServerEvent::AudioCommit { generation, .. })
                        | Ok(ServerEvent::TurnComplete { generation, .. }) => {
                            assert!(
                                generation >= min_valid_gen,
                                "stale event leaked: {generation} < {min_valid_gen}"
                            );
                        }
                        Err((_t, generation, _, _)) => {
                            assert!(
                                generation >= min_valid_gen,
                                "stale binary leaked: {generation} < {min_valid_gen}"
                            );
                        }
                        _ => {}
                    }
                }

                // Trigger speculative pre-warm then immediately barge in.
                send_ctrl(
                    &mut sink,
                    &ClientControl::AsrPartial {
                        turn_id: tid,
                        revision: 1,
                        text: format!("rapid-cancel-{cid}-{i}"),
                        stable: true,
                        confidence: 0.9,
                    },
                )
                .await;

                if i % 2 == 0 {
                    // Explicit BargeIn cancellation.
                    send_ctrl(
                        &mut sink,
                        &ClientControl::BargeIn {
                            turn_id: tid,
                            reason: "rapid_barge_in_stress".to_string(),
                            client_ts_us: 0,
                        },
                    )
                    .await;
                    loop {
                        match recv_event(&mut stream).await {
                            Ok(ServerEvent::TurnCancelled {
                                turn_id,
                                generation,
                                ..
                            }) if turn_id == tid => {
                                assert!(generation > min_valid_gen);
                                min_valid_gen = generation;
                                cancels_seen += 1;
                                break;
                            }
                            Ok(ServerEvent::SpeculativePrepared { generation, .. }) => {
                                assert!(generation >= min_valid_gen);
                            }
                            _ => {}
                        }
                    }
                } else {
                    // Mid-utterance ASR revision discard + explicit barge-in!
                    send_ctrl(
                        &mut sink,
                        &ClientControl::AsrPartial {
                            turn_id: tid,
                            revision: 2,
                            text: format!("rapid-revised-{cid}-{i}"),
                            stable: true,
                            confidence: 0.95,
                        },
                    )
                    .await;
                    loop {
                        match recv_event(&mut stream).await {
                            Ok(ServerEvent::DiscardCandidate {
                                turn_id,
                                generation,
                                ..
                            }) if turn_id == tid => {
                                assert!(generation > min_valid_gen);
                                min_valid_gen = generation;
                                cancels_seen += 1;
                                break;
                            }
                            Ok(ServerEvent::SpeculativePrepared { generation, .. }) => {
                                assert!(generation >= min_valid_gen);
                            }
                            _ => {}
                        }
                    }
                    send_ctrl(
                        &mut sink,
                        &ClientControl::BargeIn {
                            turn_id: tid,
                            reason: "rapid_post_revision_cancel".to_string(),
                            client_ts_us: 0,
                        },
                    )
                    .await;
                    loop {
                        if let Ok(ServerEvent::TurnCancelled {
                            turn_id,
                            generation,
                            ..
                        }) = recv_event(&mut stream).await
                        {
                            if turn_id == tid {
                                assert!(generation > min_valid_gen);
                                min_valid_gen = generation;
                                break;
                            }
                        }
                    }
                }
            }

            let _ = sink.send(Message::Close(None)).await;
            cancels_seen
        }));
    }

    let mut total_cancels = 0usize;
    for t in tasks {
        total_cancels += t.await.unwrap();
    }
    assert_eq!(total_cancels, 500);
    assert!(
        server
            .metrics()
            .total_discard_candidates
            .load(std::sync::atomic::Ordering::Relaxed)
            >= 500
    );

    wait_for_zero_leaks(&server).await;
    server.shutdown().await;
}

#[tokio::test]
async fn test_semaphore_backpressure_saturation_and_queue_wait_telemetry() {
    let server = GatewayServer::bind(GatewayConfig {
        max_concurrent_turns: 2,
        acquire_timeout: Duration::from_millis(80),
        pipeline: PipelineConfig::fast_for_tests(),
        ..Default::default()
    })
    .await
    .unwrap();

    // Two clients hold both permits.
    let (ws1, _) = connect_async(server.ws_url()).await.unwrap();
    let (mut sink1, mut stream1) = ws1.split();
    send_ctrl(
        &mut sink1,
        &ClientControl::TurnStart {
            turn_id: 1,
            client_ts_us: 0,
            hint: None,
        },
    )
    .await;
    assert!(matches!(
        recv_event(&mut stream1).await.unwrap(),
        ServerEvent::TurnAccepted { .. }
    ));

    let (ws2, _) = connect_async(server.ws_url()).await.unwrap();
    let (mut sink2, mut stream2) = ws2.split();
    send_ctrl(
        &mut sink2,
        &ClientControl::TurnStart {
            turn_id: 1,
            client_ts_us: 0,
            hint: None,
        },
    )
    .await;
    assert!(matches!(
        recv_event(&mut stream2).await.unwrap(),
        ServerEvent::TurnAccepted { .. }
    ));

    // Third client hits hard backpressure timeout after ~80ms.
    let (ws3, _) = connect_async(server.ws_url()).await.unwrap();
    let (mut sink3, mut stream3) = ws3.split();
    send_ctrl(
        &mut sink3,
        &ClientControl::TurnStart {
            turn_id: 99,
            client_ts_us: 0,
            hint: None,
        },
    )
    .await;

    match recv_event(&mut stream3).await.unwrap() {
        ServerEvent::BackpressureRejected {
            turn_id: 99,
            queue_wait_us,
            active_turns,
            max_concurrent_turns,
        } => {
            assert_eq!(active_turns, 2);
            assert_eq!(max_concurrent_turns, 2);
            assert!(queue_wait_us >= 70_000, "expected >=70ms wait, got {queue_wait_us}us");
        }
        other => panic!("expected BackpressureRejected, got {other:?}"),
    }
    assert_eq!(server.admission().snapshot().rejected_backpressure, 1);

    // Now test queued admission: client 3 retries while client 1 releases after 25ms.
    let release_handle = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(25)).await;
        send_ctrl(
            &mut sink1,
            &ClientControl::BargeIn {
                turn_id: 1,
                reason: "release_slot".to_string(),
                client_ts_us: 0,
            },
        )
        .await;
        let _ = recv_event(&mut stream1).await;
        let _ = sink1.send(Message::Close(None)).await;
    });

    send_ctrl(
        &mut sink3,
        &ClientControl::TurnStart {
            turn_id: 100,
            client_ts_us: 0,
            hint: None,
        },
    )
    .await;

    match recv_event(&mut stream3).await.unwrap() {
        ServerEvent::TurnAccepted {
            turn_id: 100,
            semaphore_wait_us,
            ..
        } => {
            assert!(
                semaphore_wait_us >= 15_000,
                "expected measurable semaphore queue wait, got {semaphore_wait_us}us"
            );
        }
        other => panic!("expected queued TurnAccepted, got {other:?}"),
    }

    release_handle.await.unwrap();
    let _ = sink2.send(Message::Close(None)).await;
    let _ = sink3.send(Message::Close(None)).await;
    drop(sink2);
    drop(stream2);
    drop(sink3);
    drop(stream3);
    wait_for_zero_leaks(&server).await;
    server.shutdown().await;
}

#[tokio::test]
async fn test_clean_and_abrupt_disconnect_releases_all_permits_and_tasks() {
    let server = GatewayServer::bind(GatewayConfig {
        max_concurrent_turns: 16,
        pipeline: PipelineConfig::slow_streaming_for_barge_in_test(),
        ..Default::default()
    })
    .await
    .unwrap();

    let mut handles = Vec::new();
    for i in 0..16usize {
        let url = server.ws_url();
        handles.push(tokio::spawn(async move {
            let (ws, _) = connect_async(url).await.unwrap();
            let (mut sink, mut stream) = ws.split();
            send_ctrl(
                &mut sink,
                &ClientControl::TurnStart {
                    turn_id: 1,
                    client_ts_us: 0,
                    hint: None,
                },
            )
            .await;
            let _ = recv_event(&mut stream).await.unwrap();
            send_ctrl(
                &mut sink,
                &ClientControl::AsrPartial {
                    turn_id: 1,
                    revision: 1,
                    text: format!("disconnect-test-{i}"),
                    stable: true,
                    confidence: 0.9,
                },
            )
            .await;
            if i % 2 == 0 {
                // Mid-synthesis abrupt TCP drop.
                send_ctrl(
                    &mut sink,
                    &ClientControl::TurnEnd {
                        turn_id: 1,
                        final_text: Some(format!("disconnect-test-{i}")),
                        client_ts_us: 0,
                    },
                )
                .await;
                tokio::time::sleep(Duration::from_millis(10)).await;
                drop(sink);
                drop(stream);
            } else {
                // Clean WebSocket close while speculative worker is running.
                tokio::time::sleep(Duration::from_millis(5)).await;
                let _ = sink.send(Message::Close(None)).await;
            }
        }));
    }

    for h in handles {
        h.await.unwrap();
    }

    wait_for_zero_leaks(&server).await;
    server.shutdown().await;
}

#[tokio::test]
async fn test_high_concurrency_32_clients_mixed_barge_in_race_matrix() {
    let server = GatewayServer::bind(GatewayConfig {
        max_concurrent_turns: 16,
        acquire_timeout: Duration::from_millis(1000),
        pipeline: PipelineConfig::fast_for_tests(),
        ..Default::default()
    })
    .await
    .unwrap();

    let mut handles = Vec::new();
    for cid in 0..32usize {
        let url = server.ws_url();
        handles.push(tokio::spawn(async move {
            let (ws, _) = connect_async(url).await.unwrap();
            let (mut sink, mut stream) = ws.split();
            let mut min_valid_gen = 0u64;
            let mut stale_overwrites = 0u64;

            for t in 1..=10u64 {
                send_ctrl(
                    &mut sink,
                    &ClientControl::TurnStart {
                        turn_id: t,
                        client_ts_us: 0,
                        hint: None,
                    },
                )
                .await;

                loop {
                    match recv_event(&mut stream).await {
                        Ok(ServerEvent::TurnAccepted {
                            turn_id,
                            generation,
                            ..
                        }) if turn_id == t => {
                            min_valid_gen = min_valid_gen.max(generation);
                            break;
                        }
                        Ok(ServerEvent::AudioCommit { generation, .. })
                        | Ok(ServerEvent::TurnComplete { generation, .. }) => {
                            if generation < min_valid_gen {
                                stale_overwrites += 1;
                            }
                        }
                        Err((_, generation, _, _)) if generation < min_valid_gen => {
                            stale_overwrites += 1;
                        }
                        _ => {}
                    }
                }

                if t % 3 == 0 {
                    // ASR revision + completion.
                    send_ctrl(
                        &mut sink,
                        &ClientControl::AsrPartial {
                            turn_id: t,
                            revision: 1,
                            text: format!("draft-{cid}-{t}"),
                            stable: true,
                            confidence: 0.8,
                        },
                    )
                    .await;
                    send_ctrl(
                        &mut sink,
                        &ClientControl::AsrPartial {
                            turn_id: t,
                            revision: 2,
                            text: format!("final-{cid}-{t}"),
                            stable: true,
                            confidence: 0.95,
                        },
                    )
                    .await;
                    send_ctrl(
                        &mut sink,
                        &ClientControl::TurnEnd {
                            turn_id: t,
                            final_text: Some(format!("final-{cid}-{t}")),
                            client_ts_us: 0,
                        },
                    )
                    .await;
                    loop {
                        match recv_event(&mut stream).await {
                            Ok(ServerEvent::DiscardCandidate { generation, .. }) => {
                                min_valid_gen = min_valid_gen.max(generation);
                            }
                            Ok(ServerEvent::TurnComplete {
                                turn_id,
                                generation,
                                ..
                            }) => {
                                if generation < min_valid_gen {
                                    stale_overwrites += 1;
                                }
                                if turn_id == t {
                                    break;
                                }
                            }
                            Err((_, generation, _, _)) if generation < min_valid_gen => {
                                stale_overwrites += 1;
                            }
                            _ => {}
                        }
                    }
                } else if t % 3 == 1 {
                    // Mid-turn explicit barge-in.
                    send_ctrl(
                        &mut sink,
                        &ClientControl::TurnEnd {
                            turn_id: t,
                            final_text: Some(format!("barge-{cid}-{t}")),
                            client_ts_us: 0,
                        },
                    )
                    .await;
                    tokio::time::sleep(Duration::from_millis(2)).await;
                    send_ctrl(
                        &mut sink,
                        &ClientControl::BargeIn {
                            turn_id: t,
                            reason: "matrix_barge".to_string(),
                            client_ts_us: 0,
                        },
                    )
                    .await;
                    loop {
                        match recv_event(&mut stream).await {
                            Ok(ServerEvent::TurnCancelled { generation, .. }) => {
                                min_valid_gen = min_valid_gen.max(generation);
                                break;
                            }
                            Err((_, generation, _, _)) if generation < min_valid_gen => {
                                stale_overwrites += 1;
                            }
                            _ => {}
                        }
                    }
                } else {
                    // Standard speculative cache hit or cold turn.
                    send_ctrl(
                        &mut sink,
                        &ClientControl::TurnEnd {
                            turn_id: t,
                            final_text: Some(format!("shared-query-{}", t % 4)),
                            client_ts_us: 0,
                        },
                    )
                    .await;
                    loop {
                        match recv_event(&mut stream).await {
                            Ok(ServerEvent::TurnComplete {
                                turn_id,
                                generation,
                                ..
                            }) => {
                                if generation < min_valid_gen {
                                    stale_overwrites += 1;
                                }
                                if turn_id == t {
                                    break;
                                }
                            }
                            Err((_, generation, _, _)) if generation < min_valid_gen => {
                                stale_overwrites += 1;
                            }
                            _ => {}
                        }
                    }
                }
            }
            let _ = sink.send(Message::Close(None)).await;
            stale_overwrites
        }));
    }

    let mut total_stale = 0;
    for h in handles {
        total_stale += h.await.unwrap();
    }
    assert_eq!(total_stale, 0, "expected 0 stale overwrites across 320 concurrent turns");
    assert!(server.admission().snapshot().peak_concurrent_turns <= 16);

    wait_for_zero_leaks(&server).await;
    server.shutdown().await;
}

#[tokio::test]
async fn test_invalid_json_and_malformed_pcm_handled_without_session_crash() {
    let server = GatewayServer::bind(GatewayConfig {
        pipeline: PipelineConfig::fast_for_tests(),
        ..Default::default()
    })
    .await
    .unwrap();
    let (ws, _) = connect_async(server.ws_url()).await.unwrap();
    let (mut sink, mut stream) = ws.split();

    // Send malformed JSON.
    sink.send(Message::Text("{not valid json".into()))
        .await
        .unwrap();
    match recv_event(&mut stream).await.unwrap() {
        ServerEvent::Error { code, .. } => assert_eq!(code, "invalid_control_json"),
        other => panic!("expected invalid_control_json Error, got {other:?}"),
    }

    // Send truncated binary frame.
    sink.send(Message::Binary(vec![1u8, 2, 3].into()))
        .await
        .unwrap();
    match recv_event(&mut stream).await.unwrap() {
        ServerEvent::Error { code, .. } => assert_eq!(code, "pcm_frame_too_short"),
        other => panic!("expected pcm_frame_too_short Error, got {other:?}"),
    }

    // Session must remain healthy for subsequent valid Ping.
    send_ctrl(
        &mut sink,
        &ClientControl::Ping {
            seq: 77,
            client_ts_us: 12345,
        },
    )
    .await;
    match recv_event(&mut stream).await.unwrap() {
        ServerEvent::Pong {
            seq: 77,
            client_ts_us: 12345,
        } => {}
        other => panic!("expected Pong, got {other:?}"),
    }

    let _ = sink.send(Message::Close(None)).await;
    drop(sink);
    drop(stream);
    wait_for_zero_leaks(&server).await;
    server.shutdown().await;
}

#[tokio::test]
async fn test_stats_request_and_ping_pong_control_plane() {
    let server = GatewayServer::bind(GatewayConfig {
        pipeline: PipelineConfig::fast_for_tests(),
        ..Default::default()
    })
    .await
    .unwrap();
    let (ws, _) = connect_async(server.ws_url()).await.unwrap();
    let (mut sink, mut stream) = ws.split();

    send_ctrl(&mut sink, &ClientControl::StatsRequest).await;
    match recv_event(&mut stream).await.unwrap() {
        ServerEvent::GatewaySnapshot(snap) => {
            assert_eq!(snap.active_sessions, 1);
            assert_eq!(snap.active_turns, 0);
            #[cfg(target_os = "linux")]
            assert!(snap.rss_kb.unwrap_or(0) > 0);
        }
        other => panic!("expected GatewaySnapshot, got {other:?}"),
    }

    let _ = sink.send(Message::Close(None)).await;
    drop(sink);
    drop(stream);
    wait_for_zero_leaks(&server).await;
    server.shutdown().await;
}
