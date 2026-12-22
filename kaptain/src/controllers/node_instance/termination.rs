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

//! Protect registered Nodes and drain them before releasing their instances.

use std::time::Duration;

use futures_util::{TryStreamExt, stream};
use http::StatusCode;
use k8s_openapi::api::core::v1::{Node, Pod, Taint};
use k8s_openapi::api::storage::v1::VolumeAttachment;
use kaptain_api::v1alpha1::NodeInstance;
use kube::api::{DeleteParams, EvictParams, ListParams, Preconditions};
use kube::core::FinalizerExt;
use kube::{Api, ResourceExt};
use serde_json::json;
use tokio::time::timeout;

use super::{Controller, Error, FINALIZER, LiveList};
use crate::model::node::{NO_SCHEDULE, TAINT_DISRUPTING};
use crate::model::pod::{completed, node_local};
use crate::providers::instance::InstanceProvider;

pub(super) const DRAIN_INTERVAL: Duration = Duration::from_secs(5);
const EVICTION_CONCURRENCY: usize = 4;

fn delete_params(obj: &impl ResourceExt) -> DeleteParams {
    DeleteParams::default().preconditions(Preconditions {
        uid: obj.uid(),
        resource_version: None,
    })
}

impl<P: InstanceProvider> Controller<P> {
    // Both deletion entry points converge on the NodeInstance finalizer.
    pub(super) async fn delete_instance(&self, ni: &NodeInstance) -> Result<(), Error> {
        self.api.delete(&ni.name_any(), &delete_params(ni)).await?;
        Ok(())
    }

    pub(super) async fn drain_node(&self, ni: &NodeInstance) -> Result<Option<Node>, Error> {
        let registered = ni.status.as_ref().and_then(|s| s.node_name.as_deref());
        let Some(id) = ni.status.as_ref().and_then(|s| s.provider_id.as_deref()) else {
            if registered.is_some() {
                return Err(Error::Invalid("registered NodeInstance has no providerID"));
            }
            return Ok(None);
        };
        let node = self.registrations.resolve_node(&self.node_api, id).await?;
        if let Some(node) = &node {
            self.cordon(node).await?;
            evict_pods(&self.pod_api, &node.name_any()).await?;
        }
        wait_for_volumes(
            &self.attachment_api,
            &self.attachments,
            node.as_ref(),
            registered,
        )
        .await?;
        Ok(node)
    }

    async fn cordon(&self, node: &Node) -> Result<(), Error> {
        let spec = node
            .spec
            .as_ref()
            .ok_or(Error::Invalid("missing Node spec"))?;
        let disrupting = spec
            .taints
            .iter()
            .flatten()
            .any(|t| t.key == TAINT_DISRUPTING && t.effect == NO_SCHEDULE);
        if disrupting && spec.unschedulable == Some(true) {
            return Ok(());
        }
        let mut taints = spec.taints.clone().unwrap_or_default();
        if !disrupting {
            taints.push(Taint {
                key: TAINT_DISRUPTING.into(),
                effect: NO_SCHEDULE.into(),
                ..Default::default()
            });
        }
        let patch = json!({"spec": {"unschedulable": true, "taints": taints}});
        self.patch_node(node, patch).await?;
        tracing::info!(node = %node.name_any(), "Cordoned node for termination");
        Err(Error::Draining)
    }

    pub(super) async fn release_node(&self, mut node: Node) -> Result<(), Error> {
        if node.metadata.deletion_timestamp.is_none() {
            self.node_api
                .delete(&node.name_any(), &delete_params(&node))
                .await?;
            // Read the post-delete resourceVersion before removing our finalizer.
            return Err(Error::Draining);
        }
        if node.remove_finalizer(FINALIZER) {
            let patch = json!({"metadata": {"finalizers": node.finalizers()}});
            self.patch_node(&node, patch).await?;
        }
        Ok(())
    }
}

pub(super) async fn wait_for_volumes(
    api: &Api<VolumeAttachment>,
    attachments: &LiveList,
    node: Option<&Node>,
    registered: Option<&str>,
) -> Result<(), Error> {
    if node.and_then(|n| n.status.as_ref()).is_some_and(|s| {
        s.volumes_in_use.as_ref().is_some_and(|v| !v.is_empty())
            || s.volumes_attached.as_ref().is_some_and(|v| !v.is_empty())
    }) {
        return Err(Error::Draining);
    }
    // Attachments can outlive a Node, including one replaced under another name.
    let current = node.and_then(|n| n.metadata.name.as_deref());
    if registered.is_none() && current.is_none() {
        return Ok(());
    }
    // VolumeAttachment does not support a spec.nodeName field selector.
    let attached = attachments.keys(api, |a| Some(&a.spec.node_name)).await?;
    for name in [registered, current].into_iter().flatten() {
        if attached.contains(name) {
            tracing::debug!(node = name, "Waiting for volume detachment");
            return Err(Error::Draining);
        }
    }
    Ok(())
}

pub(super) async fn evict_pods(pods: &Api<Pod>, node: &str) -> Result<(), Error> {
    let params = ListParams::default().fields(&format!("spec.nodeName={node}"));
    let mut items = pods.list(&params).await?.items;
    // Like kubectl drain --ignore-daemonsets --delete-emptydir-data, allow emptyDir data loss.
    items.retain(|p| !completed(p) && !node_local(p));
    if items.is_empty() {
        return Ok(());
    }
    stream::iter(items.into_iter().map(Ok))
        .try_for_each_concurrent(EVICTION_CONCURRENCY, |pod| evict(pods, pod))
        .await?;
    // An accepted eviction does not mean the pod has finished terminating.
    Err(Error::Draining)
}

async fn evict(pods: &Api<Pod>, pod: Pod) -> Result<(), Error> {
    if pod.metadata.deletion_timestamp.is_some() {
        return Ok(());
    }
    let namespace = pod
        .namespace()
        .ok_or(Error::Invalid("pod has no namespace"))?;
    let api = pods.clone().constrain(&namespace);
    let params = EvictParams {
        delete_options: Some(delete_params(&pod)),
        ..Default::default()
    };
    let name = pod.name_any();
    // kube-client retries HTTP 429 internally. Bound each call, never the drain itself.
    match timeout(DRAIN_INTERVAL, api.evict(&name, &params)).await {
        Ok(Ok(_)) => tracing::debug!(namespace, pod = name, "Evicted pod"),
        Ok(Err(kube::Error::Api(s))) if s.is_not_found() => {}
        Ok(Err(kube::Error::Api(s))) if s.code == StatusCode::TOO_MANY_REQUESTS.as_u16() => {
            tracing::debug!(
                namespace,
                pod = name,
                reason = s.message,
                "Eviction deferred"
            );
        }
        Ok(Err(e)) => return Err(e.into()),
        Err(_) => tracing::debug!(namespace, pod = name, "Eviction still pending"),
    }
    Ok(())
}
