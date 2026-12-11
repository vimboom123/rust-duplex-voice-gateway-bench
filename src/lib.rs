pub mod admission;
pub mod metrics;
pub mod protocol;
pub mod session;
pub mod speculative;
pub mod upstream;

use crate::admission::AdmissionController;
use crate::metrics::GatewayMetrics;
use crate::session::{handle_session, GatewayContext};
use crate::speculative::SpeculativeCache;
use crate::upstream::{PipelineConfig, SimulatedPipeline, UpstreamPipeline};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio_tungstenite::accept_async;

/// Top-level gateway server configuration.
#[derive(Debug, Clone)]
pub struct GatewayConfig {
    pub bind_addr: String,
    pub max_concurrent_turns: usize,
    pub acquire_timeout: Duration,
    pub cache_capacity: usize,
    pub idle_timeout: Duration,
    pub pipeline: PipelineConfig,
}

impl Default for GatewayConfig {
    fn default() -> Self {
        Self {
            bind_addr: "127.0.0.1:0".to_string(),
            max_concurrent_turns: 128,
            acquire_timeout: Duration::from_millis(250),
            cache_capacity: 1024,
            idle_timeout: Duration::from_secs(60),
            pipeline: PipelineConfig::default(),
        }
    }
}

/// Running full-duplex WebSocket voice gateway handle.
pub struct GatewayServer {
    addr: SocketAddr,
    ctx: Arc<GatewayContext>,
    shutdown_tx: watch::Sender<bool>,
    accept_handle: JoinHandle<()>,
}

impl GatewayServer {
    pub async fn bind(cfg: GatewayConfig) -> std::io::Result<Self> {
        let pipeline: Arc<dyn UpstreamPipeline> = Arc::new(SimulatedPipeline::new(cfg.pipeline.clone()));
        Self::bind_with_pipeline(cfg, pipeline).await
    }

    pub async fn bind_with_pipeline(
        cfg: GatewayConfig,
        pipeline: Arc<dyn UpstreamPipeline>,
    ) -> std::io::Result<Self> {
        let listener = TcpListener::bind(&cfg.bind_addr).await?;
        let addr = listener.local_addr()?;

        let ctx = Arc::new(GatewayContext {
            admission: AdmissionController::new(cfg.max_concurrent_turns, cfg.acquire_timeout),
            cache: SpeculativeCache::new(cfg.cache_capacity),
            metrics: GatewayMetrics::new(),
            pipeline,
            idle_timeout: cfg.idle_timeout,
        });

        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
        let accept_ctx = Arc::clone(&ctx);

        let accept_handle = tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    _ = shutdown_rx.changed() => break,
                    accepted = listener.accept() => {
                        match accepted {
                            Ok((stream, _peer)) => {
                                let _ = stream.set_nodelay(true);
                                let session_ctx = Arc::clone(&accept_ctx);
                                let task_guard = session_ctx.metrics.track_task();
                                tokio::spawn(async move {
                                    let _guard = task_guard;
                                    if let Ok(ws_stream) = accept_async(stream).await {
                                        handle_session(ws_stream, session_ctx).await;
                                    }
                                });
                            }
                            Err(_) => {
                                tokio::time::sleep(Duration::from_millis(5)).await;
                            }
                        }
                    }
                }
            }
        });

        Ok(Self {
            addr,
            ctx,
            shutdown_tx,
            accept_handle,
        })
    }

    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    pub fn ws_url(&self) -> String {
        format!("ws://{}", self.addr)
    }

    pub fn metrics(&self) -> &Arc<GatewayMetrics> {
        &self.ctx.metrics
    }

    pub fn admission(&self) -> &Arc<AdmissionController> {
        &self.ctx.admission
    }

    pub fn cache(&self) -> &Arc<SpeculativeCache> {
        &self.ctx.cache
    }

    pub async fn shutdown(self) {
        let _ = self.shutdown_tx.send(true);
        let _ = self.accept_handle.await;
    }
}
