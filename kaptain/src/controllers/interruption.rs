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

//! Handle cloud-initiated node interruptions independently of voluntary disruption rules.

mod replacement;

use std::sync::Arc;

use k8s_openapi::api::core::v1::{Node, Pod};
use k8s_openapi::jiff::Timestamp;
use kaptain_api::core::v1alpha1::{NodeInstance, NodePool};
use kaptain_api::interruption::{INTERRUPTION_ANNOTATION, InterruptionKind, InterruptionNotice};
use kube::api::{DeleteParams, Preconditions};
use kube::runtime::controller::Action;
use kube::runtime::reflector::ObjectRef;
use kube::{Api, Client, ResourceExt};
use tokio::sync::Mutex;

use super::disruption::Activity;
use super::provisioning::{ReplacementWriter, Simulator};
use crate::config::InterruptionStrategy;
use crate::labels::{LABEL_CAPACITY_TYPE, LABEL_INSTANCE_TYPE, LABEL_ZONE};
use crate::model::instance_type::CapacityType;
use crate::model::node::{interrupted, provider_id};
use crate::providers::catalog::InstanceCatalog;
use crate::runtime::{CONFLICT_RETRY_INTERVAL, Manager, Reconciler, SharedStore};

struct Controller<C, S> {
    strategy: InterruptionStrategy,
    catalog: Arc<C>,
    scheduler: Mutex<S>,
    activity: Activity,
    instances: SharedStore<NodeInstance>,
    pools: SharedStore<NodePool>,
    node_api: Api<Node>,
    instance_api: Api<NodeInstance>,
    pod_api: Api<Pod>,
}

pub(super) fn register<C, S>(
    manager: &mut Manager,
    client: Client,
    catalog: Arc<C>,
    scheduler: S,
    activity: Activity,
    strategy: InterruptionStrategy,
) where
    C: InstanceCatalog,
    S: Simulator + ReplacementWriter,
{
    let node_api = Api::all(client.clone());
    let instance_api = Api::all(client.clone());
    let pools = manager.store(&Api::all(client.clone()));
    let pod_api = Api::all(client);
    let controller = Controller {
        strategy,
        catalog,
        scheduler: Mutex::new(scheduler),
        activity,
        instances: manager.store(&instance_api),
        pools,
        node_api,
        instance_api: instance_api.clone(),
        pod_api,
    };
    let mut builder = manager.controller(controller);
    if strategy == InterruptionStrategy::ReplaceBeforeDrain {
        builder = builder.watch(&instance_api, |nodes, _| {
            nodes
                .state()
                .into_iter()
                .filter(|node| interrupted(node))
                .map(|node| ObjectRef::from_obj(node.as_ref()))
                .collect()
        });
    }
    builder.register();
}

impl<C, S> Reconciler for Controller<C, S>
where
    C: InstanceCatalog,
    S: Simulator + ReplacementWriter,
{
    type Resource = Node;
    type Error = kube::Error;

    fn api(&self) -> &Api<Node> {
        &self.node_api
    }

    fn should_enqueue(node: &Node) -> bool {
        interrupted(node)
    }

    async fn reconcile(&self, node: Arc<Node>) -> Result<Action, kube::Error> {
        self.reconcile_at(&node, Timestamp::now()).await
    }
}

impl<C, S> Controller<C, S>
where
    C: InstanceCatalog,
    S: Simulator + ReplacementWriter,
{
    async fn reconcile_at(&self, node: &Node, now: Timestamp) -> Result<Action, kube::Error> {
        let Some(raw) = node.annotations().get(INTERRUPTION_ANNOTATION) else {
            return Ok(Action::await_change());
        };
        if node.metadata.deletion_timestamp.is_some() {
            return Ok(Action::await_change());
        }
        let node_name = node.name_any();
        let notice: InterruptionNotice = match serde_json::from_str(raw) {
            Ok(notice) => notice,
            Err(error) => {
                tracing::warn!(node = node_name, %error, "Ignoring invalid interruption annotation");
                return Ok(Action::await_change());
            }
        };
        let InterruptionKind::Terminate = notice.kind;

        let Ok(instances) = self.instances.ready().await else {
            return Ok(Action::requeue(CONFLICT_RETRY_INTERVAL));
        };
        let instances = instances.state();
        let Some(cached_ni) = find_instance(&instances, node, &node_name) else {
            return Ok(Action::await_change());
        };
        // Read the live NodeInstance to avoid racing our own replacement annotation or deletion.
        let Some(ni) = self.instance_api.get_opt(&cached_ni.name_any()).await? else {
            return Ok(Action::await_change());
        };
        if ni.uid() != cached_ni.uid() || !ni.spec.template_ref.is_type::<C::Template>() {
            return Ok(Action::await_change());
        }

        self.record_shortage(&ni, node).await;
        if ni.metadata.deletion_timestamp.is_some() {
            return Ok(Action::await_change());
        }
        match self.strategy {
            InterruptionStrategy::Drain => self.retire(&ni, &node_name, "drain-strategy").await,
            InterruptionStrategy::ReplaceBeforeDrain => {
                self.replace_before_drain(node, &ni, &node_name, &notice, now)
                    .await
            }
        }
    }

    async fn record_shortage(&self, ni: &NodeInstance, node: &Node) {
        let label = |key: &str| ni.labels().get(key).or_else(|| node.labels().get(key));
        let (Some(machine), Some(zone), Some(capacity)) = (
            label(LABEL_INSTANCE_TYPE),
            label(LABEL_ZONE),
            label(LABEL_CAPACITY_TYPE),
        ) else {
            return;
        };
        if capacity == CapacityType::Spot.as_str() {
            self.catalog
                .record_interruption(machine, zone, CapacityType::Spot)
                .await;
        }
    }

    async fn retire(
        &self,
        ni: &NodeInstance,
        node_name: &str,
        reason: &'static str,
    ) -> Result<Action, kube::Error> {
        let params = DeleteParams::default().preconditions(Preconditions {
            uid: ni.uid(),
            resource_version: None,
        });
        match self.instance_api.delete(&ni.name_any(), &params).await {
            Ok(_) => {
                self.activity.retire(node_name);
                tracing::info!(
                    node = node_name,
                    instance = ni.name_any(),
                    reason,
                    "Deleting interrupted NodeInstance"
                );
                Ok(Action::await_change())
            }
            Err(kube::Error::Api(status)) if status.is_not_found() => Ok(Action::await_change()),
            Err(error) => Err(error),
        }
    }
}

fn find_instance<'a>(
    instances: &'a [Arc<NodeInstance>],
    node: &Node,
    node_name: &str,
) -> Option<&'a NodeInstance> {
    let pid = provider_id(node)?;
    let mut matches = instances.iter().filter(|ni| {
        let Some(status) = ni.status.as_ref() else {
            return false;
        };
        status.provider_id.as_deref() == Some(pid)
            && status
                .node_name
                .as_deref()
                .is_none_or(|name| name == node_name)
    });
    let ni = matches.next()?;
    if matches.next().is_some() {
        tracing::warn!(
            node = node_name,
            provider_id = pid,
            "Multiple NodeInstances match interrupted node"
        );
        return None;
    }
    Some(ni.as_ref())
}

#[cfg(test)]
mod tests;
