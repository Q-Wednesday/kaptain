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

//! Publish a temporary CPU session report only while the node is bootstrapping.

use std::time::Duration;

use k8s_openapi::api::core::v1::Node;
use k8s_openapi::jiff::Timestamp;
use kaptain_api::core::v1alpha1::common::{LABEL_REGISTERED, NO_EXECUTE, TAINT_UNREGISTERED};
use kaptain_api::cpu::{
    CPU_NORMALIZATION_RATIO, CPU_NORMALIZATION_READY, CPU_NORMALIZATION_READY_TTL_SECONDS,
    CpuNormalizationReadiness,
};
use kube::api::PostParams;
use kube::{Api, ResourceExt};
use tokio::sync::oneshot;
use tokio::time::{sleep, timeout};

const POD_NAME: &str = "POD_NAME";
const POD_UID: &str = "POD_UID";
const RETRY: Duration = Duration::from_secs(2);
const RENEW: Duration = Duration::from_secs(CPU_NORMALIZATION_READY_TTL_SECONDS / 2);

#[cfg(test)]
mod tests;

fn bootstrapping(node: &Node) -> bool {
    node.spec
        .as_ref()
        .and_then(|s| s.taints.as_ref())
        .is_some_and(|taints| {
            taints
                .iter()
                .any(|t| t.key == TAINT_UNREGISTERED && t.effect == NO_EXECUTE)
        })
}

pub(super) fn report(
    node: &Node,
    baseline: &str,
    ratio: &str,
) -> Option<CpuNormalizationReadiness> {
    if baseline.is_empty() || !bootstrapping(node) {
        return None;
    }
    let (Some(node_uid), Ok(pod_name), Ok(pod_uid)) =
        (node.uid(), std::env::var(POD_NAME), std::env::var(POD_UID))
    else {
        tracing::warn!("Missing Node or Pod identity for CPU readiness");
        return None;
    };
    Some(CpuNormalizationReadiness {
        node_uid,
        pod_name,
        pod_uid,
        baseline: baseline.into(),
        ratio: ratio.into(),
        reported_at: 0,
    })
}

pub(super) async fn publish(
    nodes: &Api<Node>,
    name: &str,
    report: Option<CpuNormalizationReadiness>,
    mut stop: oneshot::Receiver<()>,
) {
    let Some(mut report) = report else { return };
    let mut delay = Duration::ZERO;
    loop {
        // Only the wait and GET can be cancelled safely. Once a PUT starts, drain
        // its response or wait out the entire validity window before cleanup.
        let read = tokio::select! {
            biased;
            _ = &mut stop => break,
            node = async { sleep(delay).await; nodes.get(name).await } => node,
        };
        delay = RETRY;
        let mut node = match read {
            Ok(node) if current(&node, name, &report) && bootstrapping(&node) => node,
            Ok(_) => return,
            Err(error) => {
                tracing::warn!(node = name, %error, "Retrying CPU readiness lookup");
                continue;
            }
        };
        if node.labels().get(LABEL_REGISTERED).map(String::as_str) != Some("true")
            || node.annotations().get(CPU_NORMALIZATION_RATIO) != Some(&report.ratio)
        {
            continue;
        }
        report.reported_at = Timestamp::now().as_second();
        let value = serde_json::to_string(&report).expect("serializable CPU readiness report");
        node.annotations_mut()
            .insert(CPU_NORMALIZATION_READY.into(), value);
        let params = PostParams::default();
        let write = nodes.replace(name, &params, &node);
        match timeout(
            Duration::from_secs(CPU_NORMALIZATION_READY_TTL_SECONDS),
            write,
        )
        .await
        {
            Ok(Ok(_)) => delay = RENEW,
            Ok(Err(error)) => tracing::warn!(node = name, %error, "Retrying CPU readiness report"),
            Err(_) => tracing::warn!(node = name, "CPU readiness report timed out"),
        }
    }
    if report.reported_at == 0 {
        return;
    }
    // Retry a concurrent Node update once. Abandoned reports also expire.
    let _ = timeout(RETRY, async {
        if let Err(kube::Error::Api(status)) = withdraw(nodes, name, &report).await
            && status.is_conflict()
        {
            let _ = withdraw(nodes, name, &report).await;
        }
    })
    .await;
}

fn current(node: &Node, name: &str, signal: &CpuNormalizationReadiness) -> bool {
    node.metadata.name.as_deref() == Some(name)
        && node.metadata.uid.as_ref() == Some(&signal.node_uid)
        && node.metadata.deletion_timestamp.is_none()
        && node.resource_version().is_some()
}

async fn withdraw(
    nodes: &Api<Node>,
    name: &str,
    signal: &CpuNormalizationReadiness,
) -> Result<(), kube::Error> {
    let mut node = nodes.get(name).await?;
    let published = node
        .annotations()
        .get(CPU_NORMALIZATION_READY)
        .and_then(|raw| serde_json::from_str::<CpuNormalizationReadiness>(raw).ok());
    if !current(&node, name, signal)
        || published
            .is_none_or(|r| r.pod_uid != signal.pod_uid || r.reported_at > signal.reported_at)
    {
        return Ok(());
    }
    node.annotations_mut().remove(CPU_NORMALIZATION_READY);
    nodes.replace(name, &PostParams::default(), &node).await?;
    Ok(())
}
