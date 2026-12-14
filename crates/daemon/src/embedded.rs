//! The embedded node: `ztreamerd` runs a Zakura node in this process. The historical stage and
//! the catch-up read the finalized database of the node. The head and the chain state come from
//! the node. The node also serves the wallet service to its p2p peers.

use std::{ops::ControlFlow, path::PathBuf, sync::Arc};

use eyre::{Result, WrapErr, ensure, eyre};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info};
use zakura_chain::parameters::Network;
use zakurad::config::ZakuradConfig;
use ztreamer_embedded::{FinalizedDb, InProcessBackend, NodeClient};
use ztreamer_index::index::range_meta::NodeId;
use ztreamer_p2p::P2pCompactService;
use ztreamer_service::{CompactService, NodeVersion};

use crate::{
    index_pass::{IndexPass, PassKind},
    lifecycle::TaskSet,
    node::{HistoricalSource, IndexTip, Node, NodeComponents, StageContext, Tail},
};

/// An embedded Zakura node, from its configuration.
#[derive(Debug)]
pub(crate) struct EmbeddedNode {
    config: ZakuradConfig,
}

impl EmbeddedNode {
    /// Loads the Zakura configuration of `zakura_config`. Zakura defaults and `ZAKURA_*`
    /// variables apply. It fails when the configuration sets the tracing or the metrics of
    /// Zakura: see [`reject_zakura_telemetry`].
    pub(crate) fn load(zakura_config: Option<PathBuf>) -> Result<Self> {
        let config = ZakuradConfig::load(zakura_config)
            .map_err(|error| eyre!(error))
            .wrap_err("load Zakura configuration")?;
        Self::from_config(config)
    }

    /// Builds an embedded node from `config`. It fails when `config` sets the tracing or the
    /// metrics of Zakura: see [`reject_zakura_telemetry`].
    ///
    /// On Regtest, clears `initial_testnet_peers` when it still equals the stock Testnet seed set
    /// so solo or offline Regtest nodes do not block on DNS resolution, while preserving any
    /// customized peer list.
    pub(crate) fn from_config(mut config: ZakuradConfig) -> Result<Self> {
        reject_zakura_telemetry(&config)?;
        if config.network.network.is_regtest()
            && config.network.initial_testnet_peers
                == ZakuradConfig::default().network.initial_testnet_peers
        {
            config.network.initial_testnet_peers.clear();
        }
        Ok(Self { config })
    }

    /// Waits until the Zakura of `client` is near the chain tip and has a finalized block. Then
    /// the node is ready for the historical stage. Breaks on shutdown.
    async fn wait_ready(
        client: &NodeClient,
        shutdown: &CancellationToken,
    ) -> Result<ControlFlow<()>> {
        info!("waiting for Zakura to sync near the chain tip");
        tokio::select! {
            result = client.wait_until_close_to_tip() => {
                result.map_err(|error| eyre!("wait for Zakura sync: {error}"))?;
            }
            _ = shutdown.cancelled() => return Ok(ControlFlow::Break(())),
        }
        info!(tip = ?client.tip(), "Zakura is near the chain tip");

        info!("waiting for Zakura's first finalized block");
        while client.database().tip().is_none() {
            debug!("Zakura has no finalized block yet");
            tokio::select! {
                _ = shutdown.cancelled() => return Ok(ControlFlow::Break(())),
                _ = tokio::time::sleep(std::time::Duration::from_secs(1)) => {}
            }
        }
        Ok(ControlFlow::Continue(()))
    }
}

impl Node for EmbeddedNode {
    type Components = EmbeddedComponents;

    /// The network of the Zakura configuration. It does not wait.
    async fn network(&mut self, _: &CancellationToken) -> Result<ControlFlow<(), Network>> {
        Ok(ControlFlow::Continue(self.config.network.network.clone()))
    }

    /// Starts Zakura on a thread of the blocking pool: the future of Zakura is not `Send`. Then
    /// waits for the services of Zakura and for [`EmbeddedNode::wait_ready`].
    async fn boot(self, tasks: &TaskSet) -> Result<ControlFlow<(), EmbeddedComponents>> {
        let Self { config } = self;
        let shutdown = tasks.shutdown();
        let p2p = Arc::new(P2pCompactService::pending());
        info!(network = %config.network.network, "starting embedded Zakura");
        let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
        let services = vec![p2p.registration()];
        let zakura_shutdown = shutdown.clone();
        tasks.spawn_on_blocking_thread(
            "Zakura",
            "Zakura stopped unexpectedly",
            move || async move {
                // Keep Zakura's large startup future on the heap while polling it.
                Box::pin(zakurad::node::run_with_services_ready(
                    config,
                    services,
                    zakura_shutdown,
                    ready_tx,
                ))
                .await
                .map_err(|error| eyre!("Zakura failed: {error}"))
            },
        );

        let services = tokio::select! {
            biased;
            _ = shutdown.cancelled() => return Ok(ControlFlow::Break(())),
            result = ready_rx => result.wrap_err("Zakura stopped before readiness")?,
        };
        let client = NodeClient::from_services(services);
        if Self::wait_ready(&client, shutdown).await?.is_break() {
            return Ok(ControlFlow::Break(()));
        }
        Ok(ControlFlow::Continue(EmbeddedComponents { client, p2p }))
    }
}

/// The components of a booted embedded node.
pub(crate) struct EmbeddedComponents {
    client: NodeClient,
    /// The Zakura p2p compact service. It gets the wallet service when the index follows the
    /// head.
    p2p: Arc<P2pCompactService>,
}

impl NodeComponents for EmbeddedComponents {
    type Historical = FinalizedHistory;
    type Finalized = FinalizedDb;
    type Head = NodeClient;
    type Wallet = InProcessBackend;

    fn historical(&self) -> FinalizedHistory {
        FinalizedHistory(self.client.finalized_db())
    }

    async fn wallet(&self) -> Result<InProcessBackend> {
        Ok(InProcessBackend::with_node(self.client.clone()))
    }

    /// The finalized database and the node. Zakura serves the index tip after
    /// [`EmbeddedNode::wait_ready`]: thus it does not wait.
    async fn tail(
        &self,
        _: IndexTip,
        _: &CancellationToken,
    ) -> Result<ControlFlow<(), Tail<FinalizedDb, NodeClient>>> {
        let tail = Tail { finalized: self.client.finalized_db(), head: self.client.clone() };
        Ok(ControlFlow::Continue(tail))
    }

    /// The Zakura of this build. It does not call the node.
    async fn node_version(&self) -> Result<NodeVersion> {
        Ok(NodeClient::version())
    }

    fn id(&self) -> NodeId {
        NodeClient::embedded_id()
    }

    /// Gives `compact` to the p2p peers of Zakura.
    fn start_following(&self, compact: &CompactService) -> Result<()> {
        self.p2p.install(compact.clone()).map_err(|error| eyre!(error))
    }
}

/// The historical source of the embedded node: a block pipeline pass over the finalized
/// database of Zakura.
pub(crate) struct FinalizedHistory(FinalizedDb);

impl HistoricalSource for FinalizedHistory {
    async fn fill(self, stage: &StageContext<'_>) -> Result<ControlFlow<()>> {
        let pass = IndexPass { kind: PassKind::Historical, source: self.0 };
        Ok(pass.run(stage).await?.map_continue(|_| ()))
    }
}

/// Fails when `config` changes the `[tracing]` or the `[metrics]` section from its default.
/// `ztreamerd` installs the one subscriber and the one recorder of the process, and Zakura
/// records to them. Thus Zakura does not read these sections, and a value there has no effect.
fn reject_zakura_telemetry(config: &ZakuradConfig) -> Result<()> {
    ensure!(
        config.tracing == Default::default(),
        "the Zakura configuration sets [tracing], but ztreamerd does not read it: use \
         --log-filter, --log-format and --otlp-endpoint"
    );
    ensure!(
        config.metrics == Default::default(),
        "the Zakura configuration sets [metrics], but ztreamerd does not read it: use \
         --metrics-listen"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::{net::UdpSocket, num::NonZeroUsize, time::Duration};

    use tokio::time::timeout;
    use tonic::transport::{Endpoint, Server};
    use tonic_health::pb::{
        HealthCheckRequest, health_check_response::ServingStatus, health_client::HealthClient,
    };
    use zakura_chain::block::genesis::regtest_genesis_block;
    use ztreamer_sync::pipeline::PipelineConfig;

    use super::*;
    use crate::{
        DaemonConfig, GrpcLimits, IndexConfig, Mode, ReadinessConfig, ServerConfig, SyncConfig,
        launcher::Launcher,
        telemetry::GrpcSpan,
        test_utils::{free_addr, latest_block_at, run_in_subprocess},
    };

    fn load(toml: &str) -> Result<EmbeddedNode> {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("zakurad.toml");
        std::fs::write(&path, toml).unwrap();
        EmbeddedNode::load(Some(path))
    }

    #[test]
    fn loads_a_configuration_with_no_telemetry_section() {
        let node = load("[network]\nnetwork = \"Testnet\"\n").unwrap();
        assert_eq!(
            node.config.network.initial_testnet_peers,
            zakura_network::Config::default().initial_testnet_peers
        );
    }

    #[test]
    fn rejects_a_tracing_section() {
        let error = load("[tracing]\nfilter = \"debug\"\n").unwrap_err();
        assert!(error.to_string().contains("[tracing]"), "{error:#}");
    }

    #[test]
    fn rejects_a_metrics_section() {
        let error = load("[metrics]\nendpoint_addr = \"127.0.0.1:9000\"\n").unwrap_err();
        assert!(error.to_string().contains("[metrics]"), "{error:#}");
    }

    #[test]
    fn regtest_clears_default_testnet_peers_and_preserves_explicit_peers() {
        let loaded_default = load("[network]\nnetwork = \"Regtest\"\n").unwrap();
        assert!(loaded_default.config.network.initial_testnet_peers.is_empty());

        let loaded_explicit = load(
            "[network]\nnetwork = \"Regtest\"\ninitial_testnet_peers = [\"127.0.0.1:18233\"]\n",
        )
        .unwrap();
        let peers: Vec<_> = loaded_explicit
            .config
            .network
            .initial_testnet_peers
            .iter()
            .map(String::as_str)
            .collect();
        assert_eq!(peers, ["127.0.0.1:18233"]);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn solo_regtest_embedded_node_serves_genesis_and_reports_serving() {
        if run_in_subprocess(
            "embedded::tests::solo_regtest_embedded_node_serves_genesis_and_reports_serving",
        ) {
            return;
        }
        let _guard = zakura_test::init();
        let native_socket = UdpSocket::bind("127.0.0.1:0").unwrap();
        let native_addr = native_socket.local_addr().unwrap();
        drop(native_socket);
        let identity_dir = tempfile::tempdir().unwrap();
        let index_dir = tempfile::tempdir().unwrap();

        let mut zakura_config = ZakuradConfig::default();
        zakura_config.network.network = Network::new_regtest(Default::default());
        zakura_config.network.listen_addr = "127.0.0.1:0".parse().unwrap();
        zakura_config.network.p2p_stack = zakura_network::P2pStack::Dual;
        zakura_config.network.initial_mainnet_peers.clear();
        zakura_config.network.cache_dir = zakura_network::CacheDir::disabled();
        zakura_config.network.identity_dir = identity_dir.path().to_owned();
        zakura_config.network.zakura.listen_addr = Some(native_addr);
        zakura_config.network.zakura.bootstrap_peers.clear();
        zakura_config.state = zakura_state::Config::ephemeral();

        let node = EmbeddedNode::from_config(zakura_config).unwrap();

        let grpc = free_addr();
        let daemon_config = DaemonConfig {
            index: IndexConfig {
                dir: index_dir.path().to_owned(),
                map_size: NonZeroUsize::new(64 << 20).unwrap(),
            },
            sync: SyncConfig {
                pipeline: PipelineConfig::default(),
                index_only: false,
                trees: true,
            },
            servers: ServerConfig {
                grpc_listen: grpc,
                tls: None,
                metrics_listen: free_addr(),
                ping_very_insecure: false,
                pq_compact_support: false,
                limits: GrpcLimits::default(),
                caches: crate::CacheConfig::default(),
                readiness: ReadinessConfig::default(),
            },
            mode: Mode::Embedded { zakura_config: None },
        };

        let signal = CancellationToken::new();
        let received = signal.clone().cancelled_owned();
        let daemon = tokio::spawn(
            Launcher::new(daemon_config, Server::builder().layer(GrpcSpan::layer())).run(
                node,
                async move {
                    received.await;
                    Ok(())
                },
            ),
        );

        let genesis_hash = regtest_genesis_block().hash();
        let latest = latest_block_at(grpc, 0, Duration::from_secs(30)).await;
        assert_eq!(latest.height, 0);
        assert_eq!(latest.hash, genesis_hash.0);

        let channel =
            Endpoint::from_shared(format!("http://{grpc}")).unwrap().connect().await.unwrap();
        let health = HealthClient::new(channel)
            .check(HealthCheckRequest { service: String::new() })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(health.status(), ServingStatus::Serving);

        signal.cancel();
        timeout(Duration::from_secs(30), daemon).await.unwrap().unwrap().unwrap();
    }
}
