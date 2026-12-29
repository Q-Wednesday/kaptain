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

//! Track NodePool template references and readiness for the current template generation.

use std::sync::Arc;

use k8s_openapi::api::core::v1::Node;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::{OwnerReference, Time};
use kaptain_api::core::v1alpha1::node_pool::{NodePoolStatus, PoolLifecycle};
use kaptain_api::core::v1alpha1::{NodeInstance, NodePool};
use kube::api::PostParams;
use kube::runtime::controller::Action;
use kube::runtime::reflector::{ObjectRef, Store};
use kube::{Api, Client, Resource, ResourceExt};

use self::TemplateResolution::{Deleting, Failed, NotFound, Resolved, UnsupportedGroupKind};
use super::conditions::{
    READY, RESOLUTION_FAILED, STATUS_FALSE, STATUS_TRUE, STATUS_UNKNOWN, TEMPLATE_DELETING,
    TEMPLATE_NOT_FOUND, TEMPLATE_REF_RESOLVED, UNSUPPORTED_GROUP_KIND, condition_status,
    set_condition, set_ready,
};
use super::defaults::REFRESH_INTERVAL;
use crate::labels::LABEL_NODE_POOL;
use crate::providers::NodeTemplate;
use crate::runtime::{Manager, RETRY_INTERVAL, Reconciler, SharedStore};

pub(super) fn controller_owner(ni: &NodeInstance) -> Option<&OwnerReference> {
    ni.owner_references()
        .iter()
        .find(|owner| owner.controller == Some(true))
}

// Recovery must still recognize the owner if the mutable pool label changed.
pub(super) fn owned_by(pool: &NodePool, ni: &NodeInstance) -> bool {
    ni.spec.template_ref.same_type_as(&pool.spec.template_ref)
        && controller_owner(ni).is_some_and(|owner| pool.metadata.uid.as_ref() == Some(&owner.uid))
}

// The Node watch can lag behind a lifecycle change. Prefer the controller owner over mutable labels.
pub(super) fn in_retiring_pool(
    pools: &Store<NodePool>,
    instance: Option<&NodeInstance>,
    node: Option<&Node>,
) -> bool {
    let owner = instance.and_then(controller_owner);
    let name = owner
        .map(|r| &r.name)
        .or_else(|| instance?.labels().get(LABEL_NODE_POOL))
        .or_else(|| node?.labels().get(LABEL_NODE_POOL));
    name.and_then(|name| pools.get(&ObjectRef::new(name)))
        .is_some_and(|pool| {
            pool.spec.lifecycle == PoolLifecycle::Retiring
                && owner.is_none_or(|r| pool.metadata.uid.as_ref() == Some(&r.uid))
        })
}

struct Controller<T: NodeTemplate> {
    node_pool_api: Api<NodePool>,
    template_store: SharedStore<T>,
}

pub(super) fn register<T: NodeTemplate>(
    manager: &mut Manager,
    kube_client: Client,
    template_api: Api<T>,
) {
    let controller = Controller {
        node_pool_api: Api::all(kube_client),
        template_store: manager.store(&template_api),
    };
    manager
        .controller(controller)
        .watch(&template_api, referencing_pools)
        .register();
}

fn referencing_pools<T: Resource<DynamicType = ()>>(
    node_pool_store: &Store<NodePool>,
    template: &T,
) -> Vec<ObjectRef<NodePool>> {
    let name = template.name_any();
    node_pool_store
        .state_filter(|pool| pool.spec.template_ref.refers_to::<T>(&name))
        .into_iter()
        .map(|pool| ObjectRef::from_obj(pool.as_ref()))
        .collect()
}

impl<T: NodeTemplate> Reconciler for Controller<T> {
    type Resource = NodePool;
    type Error = kube::Error;

    fn api(&self) -> &Api<NodePool> {
        &self.node_pool_api
    }

    async fn reconcile(&self, pool: Arc<NodePool>) -> Result<Action, kube::Error> {
        if pool.metadata.deletion_timestamp.is_some() {
            return Ok(Action::await_change());
        }
        let (status, action) = resolve_template(&pool, &self.template_store).await;
        if pool.status.as_ref() != Some(&status) {
            let mut updated = (*pool).clone();
            updated.status = Some(status);
            self.node_pool_api
                .replace_status(&pool.name_any(), &PostParams::default(), &updated)
                .await?;
        }
        Ok(action)
    }
}

enum TemplateResolution<T> {
    Resolved(Arc<T>),
    UnsupportedGroupKind,
    NotFound,
    Deleting,
    Failed,
}

async fn resolve_template<T: NodeTemplate>(
    pool: &NodePool,
    template_store: &SharedStore<T>,
) -> (NodePoolStatus, Action) {
    let template_kind = T::kind(&());
    let reference = &pool.spec.template_ref;
    let name = &reference.name;
    let (resolution, message) = if !reference.is_type::<T>() {
        (
            UnsupportedGroupKind,
            format!(
                "Expected {}/{template_kind}, got {}/{}",
                T::group(&()),
                reference.group,
                reference.kind
            ),
        )
    } else {
        match template_store.get(&ObjectRef::new(name)).await {
            Ok(Some(template)) if template.meta().deletion_timestamp.is_some() => {
                (Deleting, format!("{template_kind} {name} is being deleted"))
            }
            Ok(Some(template)) => (Resolved(template), String::new()),
            Ok(None) => (NotFound, format!("{template_kind} {name} not found")),
            Err(_) => (Failed, format!("{template_kind} cache is unavailable")),
        }
    };
    let retry = Action::requeue(RETRY_INTERVAL);
    let (state, reason, action) = match resolution {
        Resolved(_) => (
            STATUS_TRUE,
            TEMPLATE_REF_RESOLVED,
            Action::requeue(REFRESH_INTERVAL),
        ),
        UnsupportedGroupKind => (STATUS_FALSE, UNSUPPORTED_GROUP_KIND, Action::await_change()),
        NotFound => (STATUS_FALSE, TEMPLATE_NOT_FOUND, retry),
        Deleting => (STATUS_FALSE, TEMPLATE_DELETING, retry),
        Failed => (STATUS_UNKNOWN, RESOLUTION_FAILED, retry),
    };
    let generation = pool.metadata.generation.unwrap_or_default();
    let now = Time(k8s_openapi::jiff::Timestamp::now());
    let mut status = pool.status.clone().unwrap_or_default();
    status.observed_generation = Some(generation);
    set_condition(
        &mut status.conditions,
        TEMPLATE_REF_RESOLVED,
        state,
        reason,
        message.clone(),
        generation,
        &now,
    );
    let (state, message) = match resolution {
        Resolved(template) => template_readiness(template.as_ref(), &template_kind, name),
        _ => (state, message),
    };
    set_ready(&mut status.conditions, state, message, generation, &now);
    (status, action)
}

fn template_readiness<T: NodeTemplate>(
    template: &T,
    kind: &str,
    name: &str,
) -> (&'static str, String) {
    match condition_status(template.conditions(), READY, template.meta().generation) {
        STATUS_TRUE => (STATUS_TRUE, String::new()),
        STATUS_FALSE => (STATUS_FALSE, format!("{kind} {name} is not ready")),
        _ => (
            STATUS_UNKNOWN,
            format!("Waiting for {kind} {name} to report readiness for its current generation"),
        ),
    }
}

#[cfg(test)]
mod tests;
