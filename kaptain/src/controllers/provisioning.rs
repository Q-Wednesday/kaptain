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

//! Collect unschedulable pods into batches for provisioning.

mod batcher;
mod nomination;
mod pod;

use k8s_openapi::api::core::v1::Pod;
use k8s_openapi::jiff::Timestamp;
use kaptain_api::v1alpha1::NodeInstance;
use kube::runtime::reflector::ObjectRef;
use kube::{Api, Client};
use tokio::sync::mpsc;

use crate::runtime::{Manager, SharedStore};

const TRIGGER_BUFFER: usize = 128;

pub(super) fn register(manager: &mut Manager, kube_client: Client) {
    let (tx, rx) = mpsc::channel(TRIGGER_BUFFER);
    let pod_store = pod::register(manager, kube_client.clone(), tx);
    let node_instance_store = manager.store(&Api::<NodeInstance>::all(kube_client));
    manager.add(run(rx, pod_store, node_instance_store));
}

async fn run(
    mut rx: mpsc::Receiver<ObjectRef<Pod>>,
    pod_store: SharedStore<Pod>,
    node_instance_store: SharedStore<NodeInstance>,
) {
    while let Some(batch) = batcher::next(&mut rx).await {
        let Ok(instances) = node_instance_store.ready().await else {
            tracing::debug!("Deferring provisioning until the NodeInstance cache is synchronized");
            continue;
        };
        let Ok(pods) = pod_store.ready().await else {
            tracing::debug!("Deferring provisioning until the Pod cache is synchronized");
            continue;
        };
        let selection = nomination::select(pods, instances, batch, Timestamp::now());
        if selection.pending.is_empty() && selection.nominated.is_empty() {
            continue;
        }
        tracing::debug!(
            pods = selection.pending.len(),
            nominated = selection.nominated.len(),
            "Provisioning batch ready"
        );
    }
}

#[cfg(test)]
mod tests;
