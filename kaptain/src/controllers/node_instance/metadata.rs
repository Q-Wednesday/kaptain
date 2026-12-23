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

//! Synchronize NodePool labels in place while preserving unrelated Node metadata.

use std::collections::BTreeMap;
use std::sync::Arc;

use futures_util::FutureExt;
use k8s_openapi::api::core::v1::Node;
use kaptain_api::v1alpha1::{NodeInstance, NodePool};
use kube::ResourceExt;
use kube::api::{Patch, PatchParams};
use kube::runtime::reflector::ObjectRef;
use serde_json::{Map, Value, json};

use super::{Controller, Error};
use crate::controllers::{NODE_POOL_SNAPSHOT, patch_node, versioned_patch};
use crate::labels::is_custom_node_label;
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

pub(super) struct LabelUpdate {
    pub(super) patch: Map<String, Value>,
    pub(super) snapshot: String,
}

// Update only the labels in the saved spec, preserving any fields unknown to this version.
fn snapshot_labels(snapshot: &mut Value) -> Option<&mut Map<String, Value>> {
    let labels = snapshot
        .as_object_mut()?
        .entry("node")
        .or_insert_with(|| json!({}))
        .as_object_mut()?
        .entry("labels")
        .or_insert_with(|| json!({}))
        .as_object_mut()?;
    labels.values().all(Value::is_string).then_some(labels)
}

// The NodePool owns its declared keys. Manual edits on a Node do not affect this diff.
fn diff_labels(
    previous: &mut Map<String, Value>,
    desired: &BTreeMap<String, String>,
) -> Map<String, Value> {
    let mut patch = Map::new();
    previous.retain(|key, _| {
        if !is_custom_node_label(key) || desired.contains_key(key) {
            return true;
        }
        patch.insert(key.clone(), Value::Null);
        false
    });
    for (key, value) in desired {
        if !is_custom_node_label(key) || previous.get(key).and_then(Value::as_str) == Some(value) {
            continue;
        }
        previous.insert(key.clone(), value.clone().into());
        patch.insert(key.clone(), value.clone().into());
    }
    patch
}

pub(super) fn label_update(ni: &NodeInstance, pool: &NodePool) -> Option<LabelUpdate> {
    let raw = ni.annotations().get(NODE_POOL_SNAPSHOT)?;
    let mut snapshot: Value = match serde_json::from_str(raw) {
        Ok(snapshot) => snapshot,
        Err(error) => {
            tracing::warn!(node_instance = %ni.name_any(), %error, "Could not parse NodePool snapshot");
            return None;
        }
    };
    let Some(previous) = snapshot_labels(&mut snapshot) else {
        tracing::warn!(node_instance = %ni.name_any(), "Invalid node.labels in NodePool snapshot");
        return None;
    };
    let empty = BTreeMap::new();
    let desired = pool.spec.node.as_ref().map_or(&empty, |node| &node.labels);
    let patch = diff_labels(previous, desired);
    if patch.is_empty() {
        return None;
    }
    Some(LabelUpdate {
        patch,
        snapshot: snapshot.to_string(),
    })
}

impl<P: InstanceProvider> Controller<P> {
    pub(super) async fn sync_pool_labels(
        &self,
        ni: &NodeInstance,
        node: &Node,
        pool: &NodePool,
    ) -> Result<(), Error> {
        let Some(update) = label_update(ni, pool) else {
            return Ok(());
        };
        // Repeating the same merge patch is safe if the snapshot write fails.
        let changes = json!({"metadata": {"labels": update.patch}});
        patch_node(&self.node_api, node, changes).await?;
        let changes = json!({"metadata": {"annotations": {NODE_POOL_SNAPSHOT: update.snapshot}}});
        let patch = Patch::Merge(versioned_patch(ni, changes)?);
        self.api
            .patch(&ni.name_any(), &PatchParams::default(), &patch)
            .await?;
        Ok(())
    }
}
