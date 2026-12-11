# rust-duplex-voice-gateway-bench

[![Rust](https://img.shields.io/badge/Rust-Tokio%20%2B%20Tungstenite-orange.svg)](Cargo.toml)
[![Tests](https://img.shields.io/badge/Tests-16%2F16%20Passing-brightgreen.svg)](tests/gateway_concurrency_tests.rs)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

Clean-room, high-concurrency **full-duplex streaming WebSocket voice gateway** and **128-client sustained load benchmark** written in Rust (`tokio` + `tokio-tungstenite`).

Designed to verify and benchmark the core control-plane invariants required by low-latency conversational voice gateways:

- **Decoupled full-duplex WebSocket I/O**: Independent ingress reader and generation-gated egress writer (`mpsc` bounded queue) so slow writes never block barge-in interruption or PCM ingestion.
- **Bounded concurrency admission control**: `tokio::sync::Semaphore` with RAII permit ownership (`OwnedAdmissionPermit`), explicit queue-wait telemetry (`semaphore_wait_us`), and bounded backpressure timeouts.
- **Speculative ASR pre-search & bounded cache**: Background pre-warming during partial speech plus a strictly bounded FIFO canonical utterance cache (`O(max_entries)` memory footprint).
- **Race-free mid-utterance cancellation (`discard_candidate`)**: Monotonic `generation: u64` epoch tokens + `watch` cancellation channels + deterministic `JoinHandle` teardown. Every generation-gated egress frame is re-validated against `current_gen` immediately before touching the WebSocket sink, guaranteeing **0 stale overwrites** and **0 leaked background tasks or permits**.
- **Split-stage latency & RSS instrumentation**: Measures `ws_ingress_us`, `semaphore_wait_us`, `cancel_cleanup_us`, `barge_in_e2e_ms`, `speculative_hit_ms` vs `cold_turn_ms`, and per-second Linux `/proc/<pid>/status` `VmRSS` of the isolated `voice-gateway` process.

> **Methodology & Honesty Note:** All benchmark figures below come from a real `--release` execution on a single local machine over loopback TCP (`127.0.0.1`) with synthetic 16 kHz PCM frames, 30% mid-utterance revision / mid-playback barge-in traffic, and simulated upstream LLM/TTS jitter (`spec_prewarm = 8–18 ms`, `cold_ttfa = 35–95 ms`, `chunk_pacing = 5 ms`). These results validate gateway concurrency, cancellation safety, backpressure, and memory stability; they are **not** live public production traffic numbers.

---

## Sustained 128-Client `--release` Benchmark Summary

![128-Client Benchmark Summary](docs/benchmark_summary.svg)

Full machine-readable telemetry (including all 66 one-second RSS samples and post-run gateway leak snapshot) is stored in [`BENCHMARK_RESULTS.json`](BENCHMARK_RESULTS.json).

### Run Environment & Configuration

| Parameter | Value |
| --- | --- |
| Build profile | `cargo build --release` (`opt-level = 3`, `lto = "thin"`) |
| Host CPU / OS | 13th Gen Intel Core i9-13980HX (32 vCPUs), Linux WSL2 (`x86_64`) |
| Concurrent WebSocket clients | **128** (separate `load-bench` process -> `voice-gateway` process, `TCP_NODELAY`) |
| Bounded semaphore cap | **96** active turns (`acquire_timeout = 1000 ms`, active contention exercising queue wait) |
| Sustained duration | **65.14 s** |
| Workload mix | ~30% mid-utterance ASR revision (`discard_candidate`) & mid-playback `BargeIn`, ~35% speculative pre-warm/cache hit, ~35% cold unique turn |

### Throughput, Race Safety & Memory Stability

| Metric | Measured Result |
| --- | --- |
| Turns attempted / completed | **110,652** attempted (**1,698.6 turns/s**) / **94,088** completed (**1,444.3 turns/s**) |
| Mid-utterance revisions (`discard_candidate`) | **16,554** |
| Mid-playback `BargeIn` cancellations | **16,564** (**33,118** total cancel/revision events, **29.93%**) |
| Speculative hits / cold baseline turns | **55,563** hits (**20,622** cache reuses) / **38,525** cold turns |
| Total WebSocket frames / audio egress | **1,589,247** frames (**24,396 frames/s**) / **891.73 MB** PCM audio |
| Backpressure rejections | **0** (peak concurrent turns strictly capped at **96 / 96**) |
| Client-observed stale overwrites | **0** (8 stale egress frames actively intercepted & dropped server-side by epoch gate) |
| Gateway RSS (`voice-gateway` `/proc/<pid>/status`) | Cold boot **3.25 MB** -> warm (`t=5s`) **37.00 MB** -> plateau/peak **49.43 MB** -> end/post-close **34.04 MB** (steady-state drift **-2.96 MB**) |
| Post-disconnect server leak check | `active_turns = 0`, `waiting_turns = 0`, `cache_entries = 1024` (bounded cap), `0` leaked turn/speculative tasks |

### Split-Stage Latency Breakdown (Exact Microsecond Percentiles)

| Stage / Path | Samples | P50 | P95 | P99 | Max |
| --- | ---: | ---: | ---: | ---: | ---: |
| `ws_ingress_us` (JSON parse + dispatch) | 110,652 | **0 us** (mean 0.50 us) | 2 us | **3 us** | 269 us |
| `semaphore_wait_us` (128 clients -> 96 permits) | 110,652 | **18.53 ms** | 24.34 ms | **26.94 ms** | 33.89 ms |
| `cancel_cleanup_us` (server `discard_candidate`) | 33,118 | **4 us** | 17 us | **30 us** | 222 us |
| `barge_in_e2e_ms` (client `BargeIn` -> `TurnCancelled`) | 16,564 | **0.11 ms** | 0.25 ms | **0.35 ms** | 0.74 ms |
| `speculative_hit_ms` (TTFA, speculative/cache hit) | 55,563 | **2.71 ms** | 6.15 ms | **8.57 ms** | 11.46 ms |
| `revised_turn_ms` (TTFA after mid-utterance revision) | 16,554 | **2.90 ms** | 8.24 ms | **9.56 ms** | 11.46 ms |
| `cold_turn_ms` (TTFA, uncached cold baseline) | 38,525 | **66.24 ms** | 93.58 ms | **96.06 ms** | 97.25 ms |
| `total_turn_ms` (TurnStart -> TurnComplete) | 94,088 | **49.26 ms** | 114.11 ms | **120.04 ms** | 125.85 ms |

---

## Architecture Overview

```text
  Client (Full-Duplex WS)
    |-- Text JSON: TurnStart / AsrPartial / TurnEnd / BargeIn / Ping / StatsRequest
    |-- Binary PCM: [turn_id: u64][seq: u32][16kHz 16-bit LE PCM]
    v
  +-------------------------------------------------------------------------+
  | Per-Session Reader Loop (src/session.rs)                                |
  |  - Monotonic `current_gen: Arc<AtomicU64>` epoch counter                |
  |  - `AdmissionController` bounded `tokio::sync::Semaphore` + wait metric |
  |  - `SpeculativeCandidate` pre-warm + bounded FIFO `SpeculativeCache`    |
  |  - `discard_candidate()`: bump epoch -> watch cancel -> abort & join    |
  +----------------------+--------------------------------------------------+
                         | bounded mpsc::channel(64)
                         | EgressBatch { generation, gated_by_generation, frames }
                         v
  +-------------------------------------------------------------------------+
  | Decoupled Egress Writer Task (`run_egress_writer`)                      |
  |  - Re-checks `batch.generation == current_gen.load(Acquire)` per frame  |
  |  - Drops retired/cancelled frames (`stale_egress_frames_dropped`)       |
  |  - Streams `[turn_id: u64][generation: u64][seq: u32][PCM]` + events    |
  +-------------------------------------------------------------------------+
```

### Repository Layout

- [`src/protocol.rs`](src/protocol.rs) — Wire protocol (`ClientControl`, `ServerEvent`), binary PCM ingress/egress codecs, integer RMS VAD.
- [`src/admission.rs`](src/admission.rs) — Bounded `tokio::sync::Semaphore` admission controller, RAII `OwnedAdmissionPermit`, queue-wait & backpressure telemetry.
- [`src/speculative.rs`](src/speculative.rs) — Canonical utterance normalization, FNV-1a hashing, bounded FIFO `SpeculativeCache`, and race-free `SpeculativeCandidate::discard_candidate`.
- [`src/upstream.rs`](src/upstream.rs) — Pluggable `UpstreamPipeline` trait and deterministic lock-free jittered `SimulatedPipeline`.
- [`src/session.rs`](src/session.rs) — Full-duplex WebSocket session handler, monotonic epoch fencing, decoupled egress writer, and deterministic disconnect cleanup.
- [`src/metrics.rs`](src/metrics.rs) — Lock-free gateway counters, RAII `TaskGuard`, exact microsecond percentile calculator, and Linux `/proc/<pid>/status` RSS reader.
- [`src/bin/gateway.rs`](src/bin/gateway.rs) — Standalone `voice-gateway` server binary.
- [`src/bin/load_bench.rs`](src/bin/load_bench.rs) — Multi-client full-duplex WebSocket load generator, race-safety verifier, RSS sampler, and JSON/SVG/ASCII report builder.
- [`tests/gateway_concurrency_tests.rs`](tests/gateway_concurrency_tests.rs) — 16 unit and concurrency race tests.
- [`ci/github-actions.yml`](ci/github-actions.yml) — GitHub Actions CI workflow definition (`clippy -D warnings`, `cargo test`, and release `--smoke` benchmark; copy to `.github/workflows/ci.yml` when pushing with `workflow` OAuth scope).

---

## Test Suite (16 Tests)

[`tests/gateway_concurrency_tests.rs`](tests/gateway_concurrency_tests.rs) verifies:

1. Binary PCM ingress/egress framing and RMS VAD detection
2. Utterance normalization and bounded FIFO cache eviction
3. Exact microsecond percentile math
4. Full-duplex cold turn audio streaming and split-stage metrics
5. Speculative pre-warm TTFA speedup vs cold baseline
6. Cross-session speculative cache reuse across punctuation/case variants
7. Mid-utterance ASR partial revision `discard_candidate` epoch invalidation
8. Final transcript mismatch candidate discard + cold fallback
9. Mid-playback `BargeIn` during active TTS streaming with 0 stale overwrites
10. Implicit superseding `TurnStart` permit release and turn retirement
11. **500 rapid barge-in / revision cancellations** asserting 0 stale overwrites, 0 leaked tasks, and 0 leaked semaphore permits
12. Semaphore backpressure saturation (`BackpressureRejected`) and queued wait telemetry
13. Clean WebSocket close and abrupt TCP drop teardown across 16 concurrent active turns (0 leaks)
14. 32-client concurrent mixed race matrix (320 turns under cap 16, 0 stale overwrites)
15. Malformed JSON & truncated binary PCM resilience without session crash
16. Live `Ping`/`Pong` and `StatsRequest`/`GatewaySnapshot` control plane

---

## Quick Start & Reproduction

### 1. Run all unit & concurrency race tests

```bash
cargo test
```

### 2. Build `--release` binaries and run quick CI smoke benchmark (16 clients, 5s)

```bash
cargo build --release --bins
./target/release/load-bench --smoke --out-json /tmp/smoke.json --out-svg /tmp/smoke.svg
```

### 3. Reproduce the sustained 128-client benchmark (65s)

```bash
./target/release/load-bench \
  --clients 128 \
  --duration-secs 65 \
  --max-concurrency 96 \
  --acquire-timeout-ms 1000 \
  --barge-in-ratio 0.30 \
  --out-json BENCHMARK_RESULTS.json \
  --out-svg docs/benchmark_summary.svg
```

### 4. Re-render SVG chart from saved JSON results

```bash
./target/release/load-bench --render-svg-from BENCHMARK_RESULTS.json --out-svg docs/benchmark_summary.svg
```

---

## License

MIT License — see [LICENSE](LICENSE).
