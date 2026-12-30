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

//! Resolve volume topology for scheduling without changing the Pods used for nominations.

use k8s_openapi::api::core::v1::{
    NodeSelector, NodeSelectorRequirement, NodeSelectorTerm, PersistentVolume,
    PersistentVolumeClaim, Pod,
};
use k8s_openapi::api::storage::v1::StorageClass;
use kube::runtime::reflector::ObjectRef;
use kube::{Api, Client, ResourceExt};

use crate::labels::VolumeAliases;
use crate::model::requirements::IN;
use crate::runtime::{Manager, SharedStore};
use crate::scheduling::VolumeTopology;

const CLAIM_BOUND: &str = "Bound";
const CLAIM_PENDING: &str = "Pending";
const WAIT_FOR_FIRST_CONSUMER: &str = "WaitForFirstConsumer";
const NO_PROVISIONER: &str = "kubernetes.io/no-provisioner";
const SELECTED_NODE: &str = "volume.kubernetes.io/selected-node";

pub(super) struct VolumeStores {
    aliases: VolumeAliases,
    claims: SharedStore<PersistentVolumeClaim>,
    volumes: SharedStore<PersistentVolume>,
    classes: SharedStore<StorageClass>,
}

pub(super) struct Workload<'a> {
    pub(super) pod: &'a Pod,
    // None means that binding or topology is still unknown. An empty selector list is unrestricted.
    pub(super) volumes: Option<VolumeTopology>,
}

impl VolumeStores {
    pub(super) fn register(manager: &mut Manager, client: &Client, aliases: VolumeAliases) -> Self {
        Self {
            aliases,
            claims: manager.store(&Api::all(client.clone())),
            volumes: manager.store(&Api::all(client.clone())),
            classes: manager.store(&Api::all(client.clone())),
        }
    }

    pub(super) async fn resolve<'a>(&self, pods: &[&'a Pod]) -> Vec<Workload<'a>> {
        let mut workloads = Vec::with_capacity(pods.len());
        for &pod in pods {
            tokio::task::consume_budget().await;
            workloads.push(Workload {
                pod,
                volumes: self.topology(pod),
            });
        }
        workloads
    }

    fn topology(&self, pod: &Pod) -> Option<VolumeTopology> {
        let mut selectors = Vec::new();
        for volume in pod.spec.as_ref()?.volumes.iter().flatten() {
            let Some(source) = &volume.persistent_volume_claim else {
                continue;
            };
            let key = ObjectRef::new(&source.claim_name).within(pod.metadata.namespace.as_deref()?);
            let claim = self.claims.get_if_ready(&key)?;
            self.resolve_claim(&claim, &mut selectors)?;
        }
        Some(VolumeTopology {
            selectors,
            aliases: self.aliases,
        })
    }

    fn resolve_claim(
        &self,
        claim: &PersistentVolumeClaim,
        selectors: &mut Vec<NodeSelector>,
    ) -> Option<()> {
        if claim.metadata.deletion_timestamp.is_some() {
            return None;
        }
        let spec = claim.spec.as_ref()?;
        let name = spec.volume_name.as_deref().filter(|n| !n.is_empty());
        let phase = claim.status.as_ref().and_then(|s| s.phase.as_deref());
        match (phase, name) {
            (Some(CLAIM_BOUND), Some(name)) => {
                let pv = self.volumes.get_if_ready(&ObjectRef::new(name))?;
                let spec = pv.spec.as_ref()?;
                let owner = spec.claim_ref.as_ref()?;
                if pv.metadata.deletion_timestamp.is_some()
                    || owner.name != claim.metadata.name
                    || owner.namespace != claim.metadata.namespace
                    || owner.uid != claim.metadata.uid
                {
                    return None;
                }
                selectors.extend(spec.node_affinity.as_ref().and_then(|a| a.required.clone()));
            }
            (None | Some(CLAIM_PENDING), None) => {
                if spec.selector.is_some() || claim.annotations().contains_key(SELECTED_NODE) {
                    return None;
                }
                let class = self
                    .classes
                    .get_if_ready(&ObjectRef::new(spec.storage_class_name.as_deref()?))?;
                if class.metadata.deletion_timestamp.is_some()
                    || class.volume_binding_mode.as_deref() != Some(WAIT_FOR_FIRST_CONSUMER)
                    || class.provisioner == NO_PROVISIONER
                {
                    return None;
                }
                selectors.extend(storage_class_selector(&class));
            }
            // A user-specified volumeName can precede binding. Wait for the controller.
            _ => return None,
        }
        Some(())
    }
}

fn storage_class_selector(class: &StorageClass) -> Option<NodeSelector> {
    let terms = class
        .allowed_topologies
        .as_ref()
        .filter(|t| !t.is_empty())?;
    let mut node_selector_terms = Vec::with_capacity(terms.len());
    for term in terms {
        let expressions =
            term.match_label_expressions
                .iter()
                .flatten()
                .map(|e| NodeSelectorRequirement {
                    key: e.key.clone(),
                    operator: IN.into(),
                    values: Some(e.values.clone()),
                });
        node_selector_terms.push(NodeSelectorTerm {
            match_expressions: Some(expressions.collect()),
            match_fields: None,
        });
    }
    Some(NodeSelector {
        node_selector_terms,
    })
}

#[cfg(test)]
mod tests;
