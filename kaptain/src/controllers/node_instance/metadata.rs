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
use kaptain_api::core::v1alpha1::node_pool::NodeProperties;
use kaptain_api::core::v1alpha1::{NodeInstance, NodePool};
use kube::ResourceExt;
use kube::runtime::reflector::ObjectRef;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::controllers::NODE_POOL_SNAPSHOT;
use crate::controllers::node_pool::controller_owner;
use crate::labels::{is_custom_node_label, is_custom_taint_key};
use crate::runtime::SharedStore;

pub(super) fn resolve_pool(
    ni: &NodeInstance,
    pools: &SharedStore<NodePool>,
) -> Option<Arc<NodePool>> {
    let owner = controller_owner(ni)?;
    let key = ObjectRef::from_owner_ref(None, owner, ())?;
    // Drift must not delay the first Ready update while the pool cache is syncing.
    let store = pools.ready().now_or_never()?.ok()?;
    store.get(&key).filter(|pool| {
        pool.metadata.uid.as_ref() == Some(&owner.uid) && pool.metadata.deletion_timestamp.is_none()
    })
}

pub(super) struct NodeUpdate {
    pub(super) node: Option<Node>,
    pub(super) pending_labels: BTreeSet<String>,
    pub(super) snapshot: String,
}

// The NodePool owns its declared keys. Manual edits on a Node do not affect this diff.
fn diff_labels(
    previous: &mut BTreeMap<String, String>,
    desired: &BTreeMap<String, String>,
) -> BTreeSet<String> {
    let mut changed = BTreeSet::new();
    previous.retain(|key, _| {
        if !is_custom_node_label(key) || desired.contains_key(key) {
            return true;
        }
        changed.insert(key.clone());
        false
    });
    for (key, value) in desired {
        if !is_custom_node_label(key) || previous.get(key) == Some(value) {
            continue;
        }
        previous.insert(key.clone(), value.clone());
        changed.insert(key.clone());
    }
    changed
}

fn taint_key(taint: &Taint) -> (&str, &str) {
    (&taint.key, &taint.effect)
}

fn managed_taints(taints: &[Taint]) -> impl Iterator<Item = &Taint> {
    taints.iter().filter(|t| is_custom_taint_key(&t.key))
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

    // Apply changes separately so unrelated live taints never enter the snapshot.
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
    let labels = diff_labels(&mut previous.labels, &desired.labels);
    let live = node
        .spec
        .as_ref()
        .and_then(|spec| spec.taints.as_deref())
        .unwrap_or_default();
    let taints = diff_taints(&mut previous.taints, &desired.taints, live);
    if labels.is_empty() && taints.is_none() {
        return None;
    }

    let mut updated = node.clone();
    if !labels.is_empty() {
        snapshot["node"]["labels"] = json!(previous.labels);
        for key in labels {
            if node.labels().get(&key) == previous.labels.get(&key) {
                continue;
            }
            match previous.labels.get(&key) {
                Some(value) => {
                    updated.labels_mut().insert(key, value.clone());
                }
                None => {
                    updated.labels_mut().remove(&key);
                }
            }
        }
    }
    if let Some(taints) = taints {
        snapshot["node"]["taints"] = json!(previous.taints);
        if taints != live {
            updated.spec.get_or_insert_default().taints = Some(taints);
        }
    }
    // Only changed requirement labels need to wait for the Node watch.
    let pending_labels = pool
        .spec
        .requirements
        .iter()
        .filter(|rule| node.labels().get(&rule.key) != updated.labels().get(&rule.key))
        .map(|rule| rule.key.clone())
        .collect();
    Some(NodeUpdate {
        node: (updated != *node).then_some(updated),
        pending_labels,
        snapshot: snapshot.to_string(),
    })
}
