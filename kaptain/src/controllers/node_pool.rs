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

use k8s_openapi::apimachinery::pkg::apis::meta::v1::Time;
use kaptain_api::v1alpha1::{NodePool, common::ResourceStatus};
use kube::api::PostParams;
use kube::runtime::controller::Action;
use kube::runtime::reflector::{ObjectRef, Store};
use kube::{Api, Client, Resource, ResourceExt};

use self::TemplateResolution::{Deleting, Failed, NotFound, Resolved, UnsupportedKind};
use super::conditions::{
    READY, RESOLUTION_FAILED, STATUS_FALSE, STATUS_TRUE, STATUS_UNKNOWN, TEMPLATE_DELETING,
    TEMPLATE_NOT_FOUND, TEMPLATE_REF_RESOLVED, UNSUPPORTED_KIND, condition_status, set_condition,
    set_ready,
};
use super::defaults::REFRESH_INTERVAL;
use super::node_template::NodeTemplate;
use crate::runtime::{Manager, RETRY_INTERVAL, Reconciler, SharedStore, SharedWatch};

struct Controller<T: NodeTemplate> {
    pools: Api<NodePool>,
    templates: SharedStore<T>,
}

pub(super) fn register<T: NodeTemplate>(
    manager: &mut Manager,
    client: Client,
    templates: SharedWatch<T>,
) {
    let pools = Controller {
        pools: Api::all(client),
        templates: templates.cache(),
    };
    manager
        .controller(pools)
        .watch(templates, referencing_pools)
        .register();
}

fn referencing_pools<T: Resource<DynamicType = ()>>(
    store: &Store<NodePool>,
    template: &T,
) -> Vec<ObjectRef<NodePool>> {
    let kind = T::kind(&());
    let name = template.name_any();
    store
        .state_filter(|pool| {
            let reference = &pool.spec.template_ref;
            reference.kind == kind && reference.name == name
        })
        .into_iter()
        .map(|pool| ObjectRef::from_obj(pool.as_ref()))
        .collect()
}

impl<T: NodeTemplate> Reconciler for Controller<T> {
    type Resource = NodePool;
    type Error = kube::Error;

    fn api(&self) -> &Api<NodePool> {
        &self.pools
    }

    async fn reconcile(&self, pool: Arc<NodePool>) -> Result<Action, kube::Error> {
        if pool.metadata.deletion_timestamp.is_some() {
            return Ok(Action::await_change());
        }
        let (status, action) = resolve_template(&pool, &self.templates).await;
        if pool.status.as_ref() != Some(&status) {
            let mut updated = (*pool).clone();
            updated.status = Some(status);
            self.pools
                .replace_status(&pool.name_any(), &PostParams::default(), &updated)
                .await?;
        }
        Ok(action)
    }
}

enum TemplateResolution<T> {
    Resolved(Arc<T>),
    UnsupportedKind,
    NotFound,
    Deleting,
    Failed,
}

async fn resolve_template<T: NodeTemplate>(
    pool: &NodePool,
    templates: &SharedStore<T>,
) -> (ResourceStatus, Action) {
    let template_kind = T::kind(&());
    let reference = &pool.spec.template_ref;
    let name = &reference.name;
    let (resolution, message) = if reference.kind != template_kind {
        (
            UnsupportedKind,
            format!("Expected {template_kind}, got {}", reference.kind),
        )
    } else {
        match templates.get(&ObjectRef::new(name)).await {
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
        UnsupportedKind => (STATUS_FALSE, UNSUPPORTED_KIND, Action::await_change()),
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
