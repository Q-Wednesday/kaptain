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

//! Resolve AWSNodeTemplate dependencies and publish generation-aware status.

use std::fmt::Display;
use std::sync::Arc;

use futures_util::StreamExt;
use http::StatusCode;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::{Condition, Time};
use kaptain_api::v1alpha1::AWSNodeTemplate;
use kaptain_api::v1alpha1::aws_node_template::{AWSNodeTemplateStatus, SecurityGroup, Subnet};
use kube::api::PostParams;
use kube::runtime::controller::{Action, Config as ControllerConfig};
use kube::runtime::{Controller, watcher};
use kube::{Api, Client, ResourceExt};

use super::AwsProvider;
use super::security_group::SecurityGroupResolutionError;
use super::subnet::SubnetResolutionError;
use crate::controllers::conditions::{
    DEPENDENCIES_NOT_READY, DEPENDENCIES_UNKNOWN, INVALID_SELECTOR, READY, RESOLUTION_FAILED,
    RESOLVED, SECURITY_GROUPS_NOT_FOUND, SECURITY_GROUPS_READY, STATUS_FALSE, STATUS_TRUE,
    STATUS_UNKNOWN, SUBNETS_NOT_FOUND, SUBNETS_READY, set_condition,
};
use crate::controllers::defaults::{
    CONFLICT_RETRY_INTERVAL, DEFAULT_MAX_CONCURRENT_RECONCILES, REFRESH_INTERVAL, RETRY_INTERVAL,
};

struct Context {
    templates: Api<AWSNodeTemplate>,
    provider: AwsProvider,
}

/// Watch cluster-scoped templates until SIGINT or SIGTERM requests shutdown.
pub(super) async fn run(client: Client, provider: AwsProvider) {
    let templates = Api::all(client);
    let context = Arc::new(Context {
        templates: templates.clone(),
        provider,
    });
    Controller::new(templates, watcher::Config::default())
        .with_config(ControllerConfig::default().concurrency(DEFAULT_MAX_CONCURRENT_RECONCILES))
        .shutdown_on_signal()
        .run(reconcile, error_policy, context)
        .for_each(|result| async move {
            if let Err(error) = result {
                tracing::warn!(%error, "AWSNodeTemplate reconciliation failed");
            }
        })
        .await;
}

async fn reconcile(
    template: Arc<AWSNodeTemplate>,
    context: Arc<Context>,
) -> Result<Action, kube::Error> {
    if template.metadata.deletion_timestamp.is_some() {
        return Ok(Action::await_change());
    }
    let name = template.name_any();
    let (subnets, security_groups) = tokio::join!(
        context
            .provider
            .resolve_subnets(&template.spec.subnet_selector_terms),
        context
            .provider
            .resolve_security_groups(&template.spec.security_group_selector_terms),
    );
    let interval = if subnets.as_ref().is_ok_and(|subnets| !subnets.is_empty())
        && security_groups
            .as_ref()
            .is_ok_and(|groups| !groups.is_empty())
    {
        REFRESH_INTERVAL
    } else {
        RETRY_INTERVAL
    };
    if let Err(error) = &subnets {
        tracing::warn!(template = %name, %error, "Subnet resolution failed");
    }
    if let Err(error) = &security_groups {
        tracing::warn!(template = %name, %error, "Security group resolution failed");
    }
    let status = template_status(
        &template,
        subnets,
        security_groups,
        Time(k8s_openapi::jiff::Timestamp::now()),
    );
    if template.status.as_ref() != Some(&status) {
        let mut updated = (*template).clone();
        let subnets = status.subnets.len();
        let security_groups = status.security_groups.len();
        updated.status = Some(status);
        // Keep resourceVersion from this read: a concurrent spec change must
        // conflict instead of accepting results for a different generation.
        context
            .templates
            .replace_status(&name, &PostParams::default(), &updated)
            .await?;
        tracing::info!(template = %name, subnets, security_groups, "Template status updated");
    }
    Ok(Action::requeue(interval))
}

fn error_policy(_: Arc<AWSNodeTemplate>, error: &kube::Error, _: Arc<Context>) -> Action {
    match error {
        kube::Error::Api(response) if response.code == StatusCode::NOT_FOUND.as_u16() => {
            Action::await_change()
        }
        kube::Error::Api(response) if response.code == StatusCode::CONFLICT.as_u16() => {
            Action::requeue(CONFLICT_RETRY_INTERVAL)
        }
        _ => Action::requeue(RETRY_INTERVAL),
    }
}

fn template_status(
    template: &AWSNodeTemplate,
    subnets: Result<Vec<Subnet>, SubnetResolutionError>,
    security_groups: Result<Vec<SecurityGroup>, SecurityGroupResolutionError>,
    now: Time,
) -> AWSNodeTemplateStatus {
    let generation = template.metadata.generation.unwrap_or_default();
    let mut conditions = template
        .status
        .as_ref()
        .map(|status| status.conditions.clone())
        .unwrap_or_default();
    let subnets = update_candidates(
        &mut conditions,
        SUBNETS_READY,
        subnets,
        |error| matches!(error, SubnetResolutionError::InvalidSelector(_)),
        (
            SUBNETS_NOT_FOUND,
            "No subnets match the configured selectors",
        ),
        generation,
        &now,
    );
    let security_groups = update_candidates(
        &mut conditions,
        SECURITY_GROUPS_READY,
        security_groups,
        |error| matches!(error, SecurityGroupResolutionError::InvalidSelector(_)),
        (
            SECURITY_GROUPS_NOT_FOUND,
            "No security groups match the configured selectors",
        ),
        generation,
        &now,
    );
    let failed = conditions.iter().any(|condition| {
        matches!(
            condition.type_.as_str(),
            SUBNETS_READY | SECURITY_GROUPS_READY
        ) && condition.observed_generation == Some(generation)
            && condition.status == STATUS_FALSE
    });
    let (ready, reason) = if failed {
        (STATUS_FALSE, DEPENDENCIES_NOT_READY)
    } else {
        (STATUS_UNKNOWN, DEPENDENCIES_UNKNOWN)
    };
    set_condition(
        &mut conditions,
        READY,
        ready,
        reason,
        "Template dependency resolution is incomplete".to_owned(),
        generation,
        &now,
    );
    AWSNodeTemplateStatus {
        subnets,
        security_groups,
        conditions,
    }
}

fn update_candidates<T, E: Display>(
    conditions: &mut Vec<Condition>,
    kind: &str,
    result: Result<Vec<T>, E>,
    invalid_selector: impl FnOnce(&E) -> bool,
    (not_found, message): (&str, &str),
    generation: i64,
    now: &Time,
) -> Vec<T> {
    let (candidates, state, reason, message) = match result {
        Ok(items) if !items.is_empty() => (items, STATUS_TRUE, RESOLVED, String::new()),
        Ok(items) => (items, STATUS_FALSE, not_found, message.to_owned()),
        Err(error) if invalid_selector(&error) => (
            Vec::new(),
            STATUS_FALSE,
            INVALID_SELECTOR,
            error.to_string(),
        ),
        Err(error) => (
            Vec::new(),
            STATUS_UNKNOWN,
            RESOLUTION_FAILED,
            error.to_string(),
        ),
    };
    set_condition(conditions, kind, state, reason, message, generation, now);
    candidates
}

#[cfg(test)]
mod tests;
