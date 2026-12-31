// Copyright 2026 The Kaptain Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Agent bootstrap, interruption watching, and graceful shutdown.

#[cfg(test)]
mod tests;

use std::error::Error;
use std::io::IsTerminal;
use std::time::Duration;

use k8s_openapi::api::core::v1::Node;
use kaptain_api::interruption::INTERRUPTION_ANNOTATION;
#[cfg(unix)]
use kaptain_node_agent::cpu_normalization;
use kube::api::PostParams;
use kube::{Api, ResourceExt};
use tokio::time::sleep;
use tracing_subscriber::EnvFilter;
use tracing_subscriber::filter::LevelFilter;

use crate::Args;
use crate::config::{CloudProvider, Config};
use crate::providers::InterruptionProvider;
use crate::providers::aws::AWSProvider;

const DEFAULT_LOG_LEVEL: LevelFilter = LevelFilter::INFO;
const NODE_NAME_ENV: &str = "NODE_NAME";
const UPDATE_RETRY_INTERVAL: Duration = Duration::from_secs(1);

pub(crate) async fn run(args: Args) -> Result<(), Box<dyn Error>> {
    init_logging();
    let config = Config::load(args.config, args.component)?;
    if config.cloud_provider.is_none() && config.cpu_normalization_baseline.is_none() {
        tracing::info!("CPU normalization is disabled; waiting for shutdown");
        shutdown_signal().await;
        return Ok(());
    }
    let node_name = std::env::var(NODE_NAME_ENV)
        .ok()
        .filter(|value| !value.is_empty())
        .ok_or("NODE_NAME environment variable is required")?;

    tracing::info!(
        version = env!("CARGO_PKG_VERSION"),
        node = %node_name,
        component = ?args.component,
        cloud_provider = ?config.cloud_provider,
        "Starting kaptain-node-agent"
    );

    let nodes: Api<Node> = Api::all(kube::Client::try_default().await?);
    #[cfg(unix)]
    let cpu = cpu_normalization::run_with_readiness(
        &nodes,
        &node_name,
        &args.nri_socket,
        config
            .cpu_normalization_baseline
            .as_deref()
            .unwrap_or_default(),
    );
    #[cfg(not(unix))]
    let cpu = std::future::pending::<()>();
    tokio::select! {
        biased;
        () = shutdown_signal() => {}
        () = run_provider(&nodes, &node_name, config.cloud_provider) => {}
        () = cpu, if config.cpu_normalization_baseline.is_some() => {}
    }

    tracing::info!("Shutting down kaptain-node-agent");
    Ok(())
}

async fn run_provider(nodes: &Api<Node>, node_name: &str, cloud_provider: Option<CloudProvider>) {
    match cloud_provider {
        Some(CloudProvider::AWS) => {
            let mut provider = AWSProvider::load();
            watch_and_annotate(nodes, node_name, &mut provider, UPDATE_RETRY_INTERVAL).await;
        }
        None => {}
    }
    // Stay idle until the node or pod terminates to avoid unnecessary restarts.
    std::future::pending::<()>().await;
}

async fn watch_and_annotate(
    nodes: &Api<Node>,
    node_name: &str,
    provider: &mut impl InterruptionProvider,
    retry_interval: Duration,
) {
    let notice = provider.next_notice().await;
    tracing::info!(
        node = node_name,
        kind = ?notice.kind,
        time = ?notice.time,
        "Observed cloud interruption notice"
    );
    let payload = serde_json::to_string(&notice).expect("serializable interruption notice");
    loop {
        match annotate(nodes, node_name, &payload).await {
            Ok(()) => {
                tracing::info!(
                    node = node_name,
                    annotation = INTERRUPTION_ANNOTATION,
                    "Annotated node with interruption notice"
                );
                return;
            }
            Err(kube::Error::Api(status)) if status.is_not_found() => {
                tracing::info!(
                    node = node_name,
                    "Node no longer exists; skipping interruption annotation"
                );
                return;
            }
            Err(error) => {
                tracing::warn!(node = node_name, %error, "Failed to annotate node; retrying");
                sleep(retry_interval).await;
            }
        }
    }
}

async fn annotate(nodes: &Api<Node>, node_name: &str, payload: &str) -> Result<(), kube::Error> {
    // Re-read on every retry so concurrent Node updates survive a conflict.
    let mut node = nodes.get(node_name).await?;
    if node
        .annotations()
        .get(INTERRUPTION_ANNOTATION)
        .is_some_and(|value| value == payload)
    {
        return Ok(());
    }
    node.annotations_mut()
        .insert(INTERRUPTION_ANNOTATION.into(), payload.into());
    nodes
        .replace(node_name, &PostParams::default(), &node)
        .await?;
    Ok(())
}

fn init_logging() {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::builder()
                .with_default_directive(DEFAULT_LOG_LEVEL.into())
                .from_env_lossy(),
        )
        .with_ansi(std::io::stdout().is_terminal())
        .with_writer(std::io::stdout)
        .init();
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut signal) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            signal.recv().await;
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        () = ctrl_c => {}
        () = terminate => {}
    }
}
