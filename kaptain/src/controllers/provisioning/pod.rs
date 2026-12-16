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

//! Trigger provisioning only after the scheduler has rejected an unbound pod.

use std::sync::Arc;
use std::time::Duration;

use k8s_openapi::api::core::v1::Pod;
use kube::runtime::controller::Action;
use kube::runtime::reflector::{ObjectRef, Store};
use kube::runtime::watcher;
use kube::{Api, Client, ResourceExt};
use tokio::sync::mpsc::Sender;

use crate::controllers::conditions::STATUS_FALSE;
use crate::runtime::{Manager, Reconciler, SharedStore};

const RECHECK_INTERVAL: Duration = Duration::from_secs(10);
const MIRROR_POD: &str = "kubernetes.io/config.mirror";

struct Controller {
    pod_api: Api<Pod>,
    triggers: Sender<ObjectRef<Pod>>,
}

pub(super) fn register(
    manager: &mut Manager,
    kube_client: Client,
    triggers: Sender<ObjectRef<Pod>>,
) -> SharedStore<Pod> {
    let (_, pod_store) = manager
        .controller(Controller {
            pod_api: Api::all(kube_client),
            triggers,
        })
        .register();
    pod_store
}

impl Reconciler for Controller {
    type Resource = Pod;
    type Error = kube::Error;

    fn api(&self) -> &Api<Pod> {
        &self.pod_api
    }

    fn watch_config(&self) -> watcher::Config {
        watcher::Config::default().fields("spec.nodeName=")
    }

    async fn reconcile(&self, pod: Arc<Pod>) -> Result<Action, kube::Error> {
        if !provisionable(&pod) {
            return Ok(Action::await_change());
        }
        let (Some(namespace), Some(name)) = (&pod.metadata.namespace, &pod.metadata.name) else {
            return Ok(Action::await_change());
        };
        let key = ObjectRef::new(name).within(namespace);
        // The manager closes the receiver before draining controllers.
        if self.triggers.send(key).await.is_err() {
            return Ok(Action::await_change());
        }
        Ok(Action::requeue(RECHECK_INTERVAL))
    }
}

fn provisionable(pod: &Pod) -> bool {
    let (Some(spec), Some(status)) = (&pod.spec, &pod.status) else {
        return false;
    };
    if pod.metadata.deletion_timestamp.is_some()
        || !matches!(spec.node_name.as_deref(), None | Some(""))
        || !matches!(spec.scheduling_gates.as_deref(), None | Some([]))
        || !matches!(status.nominated_node_name.as_deref(), None | Some(""))
        || !matches!(status.phase.as_deref(), None | Some("Pending"))
        || pod.annotations().contains_key(MIRROR_POD)
        || pod.owner_references().iter().any(|owner| {
            owner.controller == Some(true) && matches!(owner.kind.as_str(), "DaemonSet" | "Node")
        })
    {
        return false;
    }

    status.conditions.iter().flatten().any(|condition| {
        condition.type_ == "PodScheduled"
            && condition.status == STATUS_FALSE
            && condition.reason.as_deref() == Some("Unschedulable")
    })
}

/// Check the current pod at this namespace/name when the batch closes.
pub(super) fn pending(store: &Store<Pod>, key: &ObjectRef<Pod>) -> Option<Arc<Pod>> {
    store.get(key).filter(|pod| provisionable(pod))
}
