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

//! Shared Kubernetes patch, cordon, and replacement tracking helpers for controllers.

use std::collections::HashSet;

use k8s_openapi::api::core::v1::Node;
use kaptain_api::v1alpha1::{NodeInstance, NodePool};
use kube::api::{Patch, PatchParams};
use kube::{Api, ResourceExt};
use serde_json::{Value, json};

use super::node_pool::in_retiring_pool;
use super::{conditions, disruption};
use crate::model::node::{disrupting, disruption_taints, unschedulable};
use crate::runtime::SharedStore;

// Reject concurrent changes to metadata used to build the patch.
pub(super) fn versioned_patch(
    resource: &impl ResourceExt,
    mut patch: Value,
) -> Result<Value, kube::Error> {
    let version = resource.resource_version().ok_or_else(|| {
        kube::Error::BuildRequest(kube::core::request::Error::Validation(
            "missing resourceVersion".into(),
        ))
    })?;
    patch["metadata"]["resourceVersion"] = version.into();
    Ok(patch)
}

pub(super) async fn patch_node(
    api: &Api<Node>,
    node: &Node,
    changes: Value,
) -> Result<(), kube::Error> {
    let patch = Patch::Merge(versioned_patch(node, changes)?);
    api.patch(&node.name_any(), &PatchParams::default(), &patch)
        .await?;
    Ok(())
}

/// Mark a Node unschedulable with the disruption taint. Returns `true` when patched.
pub(super) async fn cordon_node(api: &Api<Node>, node: &Node) -> Result<bool, kube::Error> {
    if disrupting(node) && unschedulable(node) {
        return Ok(false);
    }
    let taints = disruption_taints(node, true);
    patch_node(
        api,
        node,
        json!({"spec": {"unschedulable": true, "taints": taints}}),
    )
    .await?;
    Ok(true)
}

pub(super) enum ReplacementProgress {
    Waiting,
    Ready,
    Failed,
}

/// Check replacement NodeInstances and nominate any Ready destinations.
pub(super) async fn replacement_progress(
    instance_api: &Api<NodeInstance>,
    node_api: &Api<Node>,
    pools: &SharedStore<NodePool>,
    activity: &disruption::Activity,
    names: &[impl AsRef<str>],
    failed_conditions: &[&str],
    destination_ok: impl Fn(&NodeInstance, &Node) -> bool,
) -> Result<ReplacementProgress, kube::Error> {
    let Ok(pools) = pools.ready().await else {
        return Ok(ReplacementProgress::Waiting);
    };
    let mut progress = ReplacementProgress::Ready;
    let mut destinations = HashSet::new();
    for name in names {
        let Some(ni) = instance_api.get_opt(name.as_ref()).await? else {
            return Ok(ReplacementProgress::Failed);
        };
        if ni.metadata.deletion_timestamp.is_some()
            || failed_conditions
                .iter()
                .any(|kind| conditions::has_condition(&ni, kind))
        {
            return Ok(ReplacementProgress::Failed);
        }
        if !conditions::has_condition(&ni, conditions::READY) {
            progress = ReplacementProgress::Waiting;
            continue;
        }
        let Some(node_name) = ni.status.as_ref().and_then(|s| s.node_name.as_deref()) else {
            return Ok(ReplacementProgress::Failed);
        };
        let Some(node) = node_api.get_opt(node_name).await? else {
            return Ok(ReplacementProgress::Failed);
        };
        if in_retiring_pool(pools, Some(&ni), Some(&node)) || !destination_ok(&ni, &node) {
            return Ok(ReplacementProgress::Failed);
        }
        destinations.insert(node_name.to_owned());
    }
    if !destinations.is_empty() {
        activity.nominate(destinations);
    }
    Ok(progress)
}
