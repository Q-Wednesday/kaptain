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

//! Resolve NodePool template references independently of template readiness.

use std::sync::Arc;

use futures_util::StreamExt;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::Time;
use kaptain_api::v1alpha1::{NodePool, common::ResourceStatus};
use kube::api::PostParams;
use kube::core::{ApiResource, DynamicObject, PartialObjectMeta};
use kube::runtime::controller::{Action, Config as ControllerConfig};
use kube::runtime::{Controller, watcher};
use kube::{Api, Client, ResourceExt};

use super::conditions::{
    RESOLUTION_FAILED, RESOLVED, STATUS_FALSE, STATUS_TRUE, STATUS_UNKNOWN, TEMPLATE_DELETING,
    TEMPLATE_NOT_FOUND, TEMPLATE_REF_RESOLVED, UNSUPPORTED_KIND, set_condition,
};
use super::defaults::{
    CONFLICT_RETRY_INTERVAL, DEFAULT_MAX_CONCURRENT_RECONCILES, REFRESH_INTERVAL, RETRY_INTERVAL,
};

struct Context {
    pools: Api<NodePool>,
    templates: Api<DynamicObject>,
    template_kind: String,
}

pub(crate) async fn run(client: Client, template: ApiResource) {
    let pools = Api::all(client.clone());
    let context = Arc::new(Context {
        pools: pools.clone(),
        templates: Api::all_with(client, &template),
        template_kind: template.kind,
    });
    Controller::new(pools, watcher::Config::default())
        .with_config(ControllerConfig::default().concurrency(DEFAULT_MAX_CONCURRENT_RECONCILES))
        .shutdown_on_signal()
        .run(reconcile, error_policy, context)
        .for_each(|result| async move {
            if let Err(error) = result {
                tracing::warn!(%error, "NodePool reconciliation failed");
            }
        })
        .await;
}

async fn reconcile(pool: Arc<NodePool>, context: Arc<Context>) -> Result<Action, kube::Error> {
    if pool.metadata.deletion_timestamp.is_some() {
        return Ok(Action::await_change());
    }
    let lookup = context
        .templates
        .get_metadata_opt(&pool.spec.template_ref.name);
    let (status, action) = resolve_template(&pool, &context.template_kind, lookup).await;
    if pool.status.as_ref() != Some(&status) {
        let mut updated = (*pool).clone();
        updated.status = Some(status);
        context
            .pools
            .replace_status(&pool.name_any(), &PostParams::default(), &updated)
            .await?;
    }
    Ok(action)
}

fn error_policy(_: Arc<NodePool>, error: &kube::Error, _: Arc<Context>) -> Action {
    match error {
        kube::Error::Api(status) if status.is_not_found() => Action::await_change(),
        kube::Error::Api(status) if status.is_conflict() => {
            Action::requeue(CONFLICT_RETRY_INTERVAL)
        }
        _ => Action::requeue(RETRY_INTERVAL),
    }
}

async fn resolve_template(
    pool: &NodePool,
    template_kind: &str,
    lookup: impl Future<Output = kube::Result<Option<PartialObjectMeta>>>,
) -> (ResourceStatus, Action) {
    let reference = &pool.spec.template_ref;
    let name = &reference.name;
    let (state, reason, message) = if reference.kind != template_kind {
        (
            STATUS_FALSE,
            UNSUPPORTED_KIND,
            format!("Expected {template_kind}, got {}", reference.kind),
        )
    } else {
        match lookup.await {
            Ok(Some(template)) if template.metadata.deletion_timestamp.is_some() => (
                STATUS_FALSE,
                TEMPLATE_DELETING,
                format!("{template_kind} {name} is being deleted"),
            ),
            Ok(Some(_)) => (STATUS_TRUE, RESOLVED, String::new()),
            Ok(None) => (
                STATUS_FALSE,
                TEMPLATE_NOT_FOUND,
                format!("{template_kind} {name} not found"),
            ),
            Err(error) => {
                tracing::warn!(pool = %pool.name_any(), template = %name, %error, "Template lookup failed");
                (
                    STATUS_UNKNOWN,
                    RESOLUTION_FAILED,
                    format!("Failed to read {template_kind} {name}"),
                )
            }
        }
    };
    let generation = pool.metadata.generation.unwrap_or_default();
    let mut status = pool.status.clone().unwrap_or_default();
    status.observed_generation = Some(generation);
    set_condition(
        &mut status.conditions,
        TEMPLATE_REF_RESOLVED,
        state,
        reason,
        message,
        generation,
        &Time(k8s_openapi::jiff::Timestamp::now()),
    );
    let action = match reason {
        RESOLVED => Action::requeue(REFRESH_INTERVAL),
        UNSUPPORTED_KIND => Action::await_change(),
        _ => Action::requeue(RETRY_INTERVAL),
    };
    (status, action)
}

#[cfg(test)]
mod tests;
