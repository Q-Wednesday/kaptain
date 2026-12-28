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

//! Synchronize NodePool labels and taints in place.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use futures_util::FutureExt;
use k8s_openapi::api::core::v1::{Node, Taint};
use kaptain_api::v1alpha1::node_pool::NodeProperties;
use kaptain_api::v1alpha1::{NodeInstance, NodePool};
use kube::ResourceExt;
use kube::api::{Patch, PatchParams};
use kube::runtime::reflector::ObjectRef;
use serde::Deserialize;
use serde_json::{Map, Value, json};

use super::{Controller, Error};
use crate::controllers::NODE_POOL_SNAPSHOT;
use crate::controllers::ops::{patch_node, versioned_patch};
use crate::labels::is_custom_node_key;
use crate::providers::instance::InstanceProvider;
use crate::runtime::SharedStore;

pub(super) fn resolve_pool(
    ni: &NodeInstance,
    pools: &SharedStore<NodePool>,
) -> Option<Arc<NodePool>> {
    let owner = ni
        .owner_references()
        .iter()
        .find(|r| r.controller == Some(true))?;
    let key = ObjectRef::from_owner_ref(None, owner, ())?;
    // Drift must not delay the first Ready update while the pool cache is syncing.
    let store = pools.ready().now_or_never()?.ok()?;
    store.get(&key).filter(|pool| {
        pool.metadata.uid.as_ref() == Some(&owner.uid) && pool.metadata.deletion_timestamp.is_none()
    })
}

pub(super) struct NodeUpdate {
    pub(super) patch: Value,
    pub(super) pending_labels: BTreeSet<String>,
    pub(super) snapshot: String,
}

// The NodePool owns its declared keys. Manual edits on a Node do not affect this diff.
fn diff_labels(
    previous: &mut BTreeMap<String, String>,
    desired: &BTreeMap<String, String>,
) -> Map<String, Value> {
    let mut patch = Map::new();
    previous.retain(|key, _| {
        if !is_custom_node_key(key) || desired.contains_key(key) {
            return true;
        }
        patch.insert(key.clone(), Value::Null);
        false
    });
    for (key, value) in desired {
        if !is_custom_node_key(key) || previous.get(key) == Some(value) {
            continue;
        }
        previous.insert(key.clone(), value.clone());
        patch.insert(key.clone(), value.clone().into());
    }
    patch
}

fn taint_key(taint: &Taint) -> (&str, &str) {
    (&taint.key, &taint.effect)
}

fn managed_taints(taints: &[Taint]) -> impl Iterator<Item = &Taint> {
    taints.iter().filter(|t| is_custom_node_key(&t.key))
}

fn diff_taints(previous: &mut Vec<Taint>, desired: &[Taint], live: &[Taint]) -> Option<Vec<Taint>> {
    let mut removed: BTreeMap<_, _> = managed_taints(previous)
        .map(|t| (taint_key(t), t))
        .collect();
    let mut upserts = BTreeMap::new();
    for taint in managed_taints(desired) {
        let id = taint_key(taint);
        if removed.remove(&id) != Some(taint) {
            upserts.insert(id, taint);
        }
    }
    if removed.is_empty() && upserts.is_empty() {
        return None;
    }

    // Merge Patch replaces the list. Apply the same delta to the live Node and
    // the snapshot separately so unrelated taints never enter the snapshot.
    let apply = |taints: &[Taint]| {
        taints
            .iter()
            .filter(|t| {
                let id = taint_key(t);
                !removed.contains_key(&id) && !upserts.contains_key(&id)
            })
            .chain(upserts.values().copied())
            .cloned()
            .collect()
    };
    let next = apply(live);
    *previous = apply(previous);
    Some(next)
}

// Keep the original JSON so updating labels and taints preserves unknown fields.
fn parse_snapshot(raw: &str) -> serde_json::Result<(Value, NodeProperties)> {
    let snapshot: Value = serde_json::from_str(raw)?;
    let node = match snapshot.get("node") {
        Some(node @ Value::Object(_)) => NodeProperties::deserialize(node)?,
        None if snapshot.is_object() => NodeProperties::default(),
        _ => {
            return Err(serde::de::Error::custom(
                "expected a NodePool spec with optional node object",
            ));
        }
    };
    Ok((snapshot, node))
}

pub(super) fn node_update(ni: &NodeInstance, pool: &NodePool, node: &Node) -> Option<NodeUpdate> {
    let raw = ni.annotations().get(NODE_POOL_SNAPSHOT)?;
    let (mut snapshot, mut previous) = match parse_snapshot(raw) {
        Ok(parsed) => parsed,
        Err(error) => {
            tracing::warn!(node_instance = %ni.name_any(), %error, "Could not parse NodePool snapshot");
            return None;
        }
    };
    let empty = NodeProperties::default();
    let desired = pool.spec.node.as_ref().unwrap_or(&empty);
    let mut labels = diff_labels(&mut previous.labels, &desired.labels);
    let live = node
        .spec
        .as_ref()
        .and_then(|spec| spec.taints.as_deref())
        .unwrap_or_default();
    let taints = diff_taints(&mut previous.taints, &desired.taints, live);
    if labels.is_empty() && taints.is_none() {
        return None;
    }

    if !labels.is_empty() {
        snapshot["node"]["labels"] = json!(previous.labels);
        labels.retain(|key, value| node.labels().get(key).map(String::as_str) != value.as_str());
    }
    // Only keys changing in this patch need to wait for the Node watch.
    let mut pending_labels = BTreeSet::new();
    if !labels.is_empty() {
        for rule in &pool.spec.requirements {
            if labels.contains_key(&rule.key) {
                pending_labels.insert(rule.key.clone());
            }
        }
    }
    let mut patch = json!({});
    if !labels.is_empty() {
        patch["metadata"]["labels"] = Value::Object(labels);
    }
    if let Some(taints) = taints {
        patch["spec"]["taints"] = json!(taints);
        snapshot["node"]["taints"] = json!(previous.taints);
    }
    Some(NodeUpdate {
        patch,
        pending_labels,
        snapshot: snapshot.to_string(),
    })
}

impl<P: InstanceProvider> Controller<P> {
    pub(super) async fn sync_pool_changes(
        &self,
        ni: &NodeInstance,
        node: &Node,
        update: NodeUpdate,
    ) -> Result<(), Error> {
        // Repeating the same merge patch is safe if the snapshot write fails.
        if update
            .patch
            .as_object()
            .is_some_and(|patch| !patch.is_empty())
        {
            patch_node(&self.node_api, node, update.patch).await?;
        }
        let changes = json!({"metadata": {"annotations": {NODE_POOL_SNAPSHOT: update.snapshot}}});
        let patch = Patch::Merge(versioned_patch(ni, changes)?);
        self.api
            .patch(&ni.name_any(), &PatchParams::default(), &patch)
            .await?;
        Ok(())
    }
}
