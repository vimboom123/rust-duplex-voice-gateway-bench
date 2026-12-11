use duplex_voice_gateway::upstream::PipelineConfig;
use duplex_voice_gateway::{GatewayConfig, GatewayServer};
use std::io::Write;
use std::time::Duration;

fn parse_arg<T: std::str::FromStr>(args: &[String], flag: &str, default: T) -> T {
    args.windows(2)
        .find(|w| w[0] == flag)
        .and_then(|w| w[1].parse::<T>().ok())
        .unwrap_or(default)
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();

    let bind_addr = parse_arg(&args, "--bind", "127.0.0.1:8787".to_string());
    let max_concurrent_turns = parse_arg(&args, "--max-concurrency", 96usize);
    let acquire_timeout_ms = parse_arg(&args, "--acquire-timeout-ms", 500u64);
    let cache_capacity = parse_arg(&args, "--cache-capacity", 1024usize);
    let idle_timeout_secs = parse_arg(&args, "--idle-timeout-secs", 120u64);

    let pipeline = PipelineConfig {
        spec_prewarm_min_ms: parse_arg(&args, "--spec-prewarm-min-ms", 8u64),
        spec_prewarm_max_ms: parse_arg(&args, "--spec-prewarm-max-ms", 18u64),
        spec_commit_min_us: parse_arg(&args, "--spec-commit-min-us", 600u64),
        spec_commit_max_us: parse_arg(&args, "--spec-commit-max-us", 2_500u64),
        cold_ttfa_min_ms: parse_arg(&args, "--cold-ttfa-min-ms", 35u64),
        cold_ttfa_max_ms: parse_arg(&args, "--cold-ttfa-max-ms", 95u64),
        audio_chunks_per_turn: parse_arg(&args, "--audio-chunks", 5usize),
        audio_chunk_bytes: parse_arg(&args, "--audio-chunk-bytes", 1920usize),
        chunk_pacing_ms: parse_arg(&args, "--chunk-pacing-ms", 5u64),
    };

    let cfg = GatewayConfig {
        bind_addr,
        max_concurrent_turns,
        acquire_timeout: Duration::from_millis(acquire_timeout_ms),
        cache_capacity,
        idle_timeout: Duration::from_secs(idle_timeout_secs),
        pipeline,
    };

    let server = GatewayServer::bind(cfg).await?;
    let pid = std::process::id();
    println!("READY {} pid={}", server.ws_url(), pid);
    std::io::stdout().flush()?;

    tokio::signal::ctrl_c().await?;
    server.shutdown().await;
    Ok(())
}
