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

use std::collections::HashSet;
use std::fmt::Display;
use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt;
use futures_util::future::BoxFuture;
use http::StatusCode;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::{Condition, Time};
use kaptain_api::v1alpha1::AWSNodeTemplate;
use kaptain_api::v1alpha1::aws_node_template::{AMI, AWSNodeTemplateStatus, SecurityGroup, Subnet};
use kube::api::PostParams;
use kube::core::ApiResource;
use kube::runtime::controller::{Action, Config as ControllerConfig};
use kube::runtime::finalizer::{Error as FinalizerError, Event, finalizer};
use kube::runtime::reflector::Store;
use kube::runtime::{Controller as KubeController, watcher};
use kube::{Api, Client, ResourceExt};
use thiserror::Error;

use super::NodeTemplateController;
use crate::controllers::cluster_version::ClusterVersion;
use crate::controllers::conditions::{
    AMI_NOT_FOUND, AMIS_READY, DEPENDENCIES_NOT_READY, DEPENDENCIES_UNKNOWN,
    INSTANCE_PROFILE_CONFLICT, INSTANCE_PROFILE_READY, INVALID_SELECTOR, READY, RESOLUTION_FAILED,
    RESOLVED, ROLE_NOT_FOUND, SECURITY_GROUPS_NOT_FOUND, SECURITY_GROUPS_READY, STATUS_FALSE,
    STATUS_TRUE, STATUS_UNKNOWN, SUBNETS_NOT_FOUND, SUBNETS_READY, set_condition,
};
use crate::controllers::defaults::{
    CONFLICT_RETRY_INTERVAL, DEFAULT_MAX_CONCURRENT_RECONCILES, REFRESH_INTERVAL, RETRY_INTERVAL,
};
use crate::providers::aws::{
    AMIResolutionError, AWSConfigError, AWSProvider, InstanceProfileError,
    SecurityGroupResolutionError, SubnetResolutionError, profile_name,
};

const FINALIZER: &str = "kaptain.sh/awsnodetemplate";
const PROFILE_GC_INTERVAL: Duration = Duration::from_secs(3 * 60);

pub(super) struct Controller {
    templates: Api<AWSNodeTemplate>,
    cluster_version: ClusterVersion,
    provider: AWSProvider,
}

#[derive(Debug, Error)]
enum ReconcileError {
    #[error(transparent)]
    Kubernetes(#[from] kube::Error),
    #[error(transparent)]
    Profile(#[from] InstanceProfileError),
    #[error("AWSNodeTemplate is missing metadata.uid")]
    MissingUid,
    #[error("AWSNodeTemplate is missing metadata.generation")]
    MissingGeneration,
    #[error("an instance profile is still in use")]
    ProfileInUse,
    #[error("template changed during profile cleanup")]
    Stale,
}

impl Controller {
    pub(super) async fn new(client: Client) -> Result<Self, AWSConfigError> {
        let provider = AWSProvider::load().await?;
        tracing::info!(cloud_provider = "aws", "AWS clients initialized");
        Ok(Self {
            templates: Api::all(client.clone()),
            cluster_version: ClusterVersion::new(client),
            provider,
        })
    }
}

impl NodeTemplateController for Controller {
    fn resource(&self) -> ApiResource {
        ApiResource::erase::<AWSNodeTemplate>(&())
    }

    fn run(self: Arc<Self>) -> BoxFuture<'static, ()> {
        Box::pin(async move {
            let controller =
                KubeController::new(self.templates.clone(), watcher::Config::default())
                    .with_config(
                        ControllerConfig::default().concurrency(DEFAULT_MAX_CONCURRENT_RECONCILES),
                    )
                    .shutdown_on_signal();
            let store = controller.store();
            let reconciles = controller
                .run(reconcile, error_policy, self.clone())
                .for_each(|result| async move {
                    if let Err(error) = result {
                        tracing::warn!(%error, "AWSNodeTemplate reconciliation failed");
                    }
                });
            // Stop both periodic tasks when the controller shuts down.
            tokio::select! {
                () = reconciles => {}
                () = self.cluster_version.run_refresh() => {}
                () = run_profile_gc(store, &self) => {}
            }
        })
    }
}

async fn reconcile(
    template: Arc<AWSNodeTemplate>,
    context: Arc<Controller>,
) -> Result<Action, FinalizerError<ReconcileError>> {
    let result = finalizer(&context.templates, FINALIZER, template, |event| async {
        match event {
            Event::Apply(template) => resolve(&template, &context).await,
            Event::Cleanup(template) => finalize(&template, &context).await,
        }
    })
    .await;

    // Any Ok from Cleanup removes the finalizer. Requeue only outside the helper.
    match result {
        Err(FinalizerError::CleanupFailed(ReconcileError::ProfileInUse)) => {
            Ok(Action::requeue(RETRY_INTERVAL))
        }
        Err(FinalizerError::CleanupFailed(ReconcileError::Stale)) => {
            Ok(Action::requeue(CONFLICT_RETRY_INTERVAL))
        }
        other => other,
    }
}

fn template_uid(template: &AWSNodeTemplate) -> Result<&str, ReconcileError> {
    template
        .metadata
        .uid
        .as_deref()
        .ok_or(ReconcileError::MissingUid)
}

async fn resolve(
    template: &AWSNodeTemplate,
    context: &Controller,
) -> Result<Action, ReconcileError> {
    let uid = template_uid(template)?;
    let generation = template
        .metadata
        .generation
        .ok_or(ReconcileError::MissingGeneration)?;
    let name = template.name_any();
    let spec = &template.spec;
    let current = template
        .status
        .as_ref()
        .and_then(|s| s.instance_profile.as_deref());
    let (subnets, security_groups, amis, profile) = tokio::join!(
        context
            .provider
            .resolve_subnets(&spec.subnet_selector_terms),
        context
            .provider
            .resolve_security_groups(&spec.security_group_selector_terms),
        context
            .provider
            .resolve_amis(spec, context.cluster_version.get()),
        context
            .provider
            .ensure_instance_profile(uid, generation, &spec.role, current),
    );
    if let Err(error) = &subnets {
        tracing::warn!(template = %name, %error, "Subnet resolution failed");
    }
    if let Err(error) = &security_groups {
        tracing::warn!(template = %name, %error, "Security group resolution failed");
    }
    if let Err(error) = &amis {
        tracing::warn!(template = %name, %error, "AMI resolution failed");
    }
    if let Err(error) = &profile {
        tracing::warn!(template = %name, %error, "Instance profile resolution failed");
    }
    let status = template_status(
        template,
        subnets,
        security_groups,
        amis,
        profile,
        Time(k8s_openapi::jiff::Timestamp::now()),
    );
    let interval = if status
        .conditions
        .iter()
        .any(|c| c.type_ == READY && c.status == STATUS_TRUE)
    {
        REFRESH_INTERVAL
    } else {
        RETRY_INTERVAL
    };
    if template.status.as_ref() != Some(&status) {
        let mut updated = template.clone();
        updated.status = Some(status);
        // Keep resourceVersion from this read: a concurrent spec change must
        // conflict instead of accepting results for a different generation.
        let saved = context
            .templates
            .replace_status(&name, &PostParams::default(), &updated)
            .await?;
        if let Some(status) = &saved.status {
            tracing::info!(
                template = %name,
                subnets = status.subnets.len(),
                security_groups = status.security_groups.len(),
                amis = status.amis.len(),
                instance_profile = ?status.instance_profile,
                "Template status updated"
            );
        }
    }
    Ok(Action::requeue(interval))
}

async fn finalize(
    template: &AWSNodeTemplate,
    context: &Controller,
) -> Result<Action, ReconcileError> {
    let uid = template_uid(template)?;
    let mut profiles = context.provider.list_profiles(Some(uid)).await?;
    let names = profiles.take_retired(uid, &[]);
    if !names.is_empty() {
        let in_use = context.provider.associated_profiles().await?;
        cleanup_profiles(template, context, names, &in_use).await?;
    }
    Ok(Action::await_change())
}

async fn run_profile_gc(store: Store<AWSNodeTemplate>, context: &Controller) {
    loop {
        tokio::time::sleep(PROFILE_GC_INTERVAL).await;
        if let Err(error) = sweep_profiles(&store, context).await {
            tracing::warn!(%error, "Profile sweep skipped");
        }
    }
}

async fn sweep_profiles(
    store: &Store<AWSNodeTemplate>,
    context: &Controller,
) -> Result<(), InstanceProfileError> {
    let templates = store.state();
    let eligible: Vec<_> = templates
        .iter()
        .filter_map(|template| Some((template, protected_profiles(template)?)))
        .collect();
    if eligible.is_empty() {
        return Ok(());
    }

    let mut profiles = context.provider.list_profiles(None).await?;
    let mut pending = Vec::new();
    for (template, (uid, current, reserved)) in eligible {
        let names = profiles.take_retired(uid, &[current, &reserved]);
        if !names.is_empty() {
            pending.push((template, names));
        }
    }
    if pending.is_empty() {
        return Ok(());
    }

    // Finish both paginated reads before deleting anything.
    let in_use = context.provider.associated_profiles().await?;
    for (template, names) in pending {
        match cleanup_profiles(template, context, names, &in_use).await {
            Ok(()) | Err(ReconcileError::ProfileInUse | ReconcileError::Stale) => {}
            Err(error) => {
                tracing::warn!(template = %template.name_any(), %error, "Profile cleanup failed")
            }
        }
    }
    Ok(())
}

/// Do not retire the previous profile until its replacement has been published.
fn protected_profiles(template: &AWSNodeTemplate) -> Option<(&str, &str, String)> {
    let uid = template.metadata.uid.as_deref()?;
    let status = template.status.as_ref()?;
    let generation = template.metadata.generation?;
    if template.metadata.deletion_timestamp.is_some()
        || !status.conditions.iter().any(|c| {
            c.type_ == INSTANCE_PROFILE_READY
                && c.observed_generation == Some(generation)
                && c.status == STATUS_TRUE
        })
    {
        return None;
    }
    // A recovery can create the generation's profile before its status update lands.
    Some((
        uid,
        status.instance_profile.as_deref()?,
        profile_name(uid, generation),
    ))
}

async fn cleanup_profiles(
    template: &AWSNodeTemplate,
    context: &Controller,
    names: Vec<String>,
    in_use: &HashSet<String>,
) -> Result<(), ReconcileError> {
    let uid = template_uid(template)?;
    // Discard a list that could include profiles created by a newer revision.
    let current = context.templates.get_metadata(&template.name_any()).await?;
    if current.metadata.uid.as_deref() != Some(uid)
        || current.metadata.resource_version != template.metadata.resource_version
    {
        return Err(ReconcileError::Stale);
    }
    let mut result = Ok(());
    for name in names {
        if !context.provider.release_profile(uid, &name, in_use).await? {
            result = Err(ReconcileError::ProfileInUse);
        }
    }
    result
}

fn error_policy(
    _: Arc<AWSNodeTemplate>,
    error: &FinalizerError<ReconcileError>,
    _: Arc<Controller>,
) -> Action {
    use FinalizerError::{AddFinalizer, ApplyFailed, CleanupFailed, RemoveFinalizer};

    let error = match error {
        AddFinalizer(e)
        | RemoveFinalizer(e)
        | ApplyFailed(ReconcileError::Kubernetes(e))
        | CleanupFailed(ReconcileError::Kubernetes(e)) => e,
        _ => return Action::requeue(RETRY_INTERVAL),
    };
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
    amis: Result<Vec<AMI>, AMIResolutionError>,
    profile: Result<String, InstanceProfileError>,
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
    let amis = update_candidates(
        &mut conditions,
        AMIS_READY,
        amis,
        |error| matches!(error, AMIResolutionError::InvalidSelector(_)),
        (
            AMI_NOT_FOUND,
            "No available AMIs match the configured selectors",
        ),
        generation,
        &now,
    );
    let instance_profile = update_profile(&mut conditions, profile, generation, &now);
    update_ready(&mut conditions, generation, &now);
    AWSNodeTemplateStatus {
        subnets,
        security_groups,
        amis,
        instance_profile,
        conditions,
    }
}

fn update_ready(conditions: &mut Vec<Condition>, generation: i64, now: &Time) {
    let states = [
        SUBNETS_READY,
        SECURITY_GROUPS_READY,
        AMIS_READY,
        INSTANCE_PROFILE_READY,
    ]
    .map(|kind| {
        conditions
            .iter()
            .find(|c| c.type_ == kind && c.observed_generation == Some(generation))
            .map_or(STATUS_UNKNOWN, |c| c.status.as_str())
    });
    let (status, reason, message) = if states.contains(&STATUS_FALSE) {
        (
            STATUS_FALSE,
            DEPENDENCIES_NOT_READY,
            "One or more template dependencies are not ready",
        )
    } else if states.iter().all(|state| *state == STATUS_TRUE) {
        (STATUS_TRUE, RESOLVED, "")
    } else {
        (
            STATUS_UNKNOWN,
            DEPENDENCIES_UNKNOWN,
            "Template dependency resolution is incomplete",
        )
    };
    set_condition(
        conditions,
        READY,
        status,
        reason,
        message.to_owned(),
        generation,
        now,
    );
}

fn update_profile(
    conditions: &mut Vec<Condition>,
    result: Result<String, InstanceProfileError>,
    generation: i64,
    now: &Time,
) -> Option<String> {
    use InstanceProfileError as Error;

    let (status, reason, message) = match &result {
        Ok(_) => (STATUS_TRUE, RESOLVED, String::new()),
        Err(error) => {
            let (status, reason) = match error {
                Error::RoleNotFound(_) => (STATUS_FALSE, ROLE_NOT_FOUND),
                Error::Conflict(_) => (STATUS_FALSE, INSTANCE_PROFILE_CONFLICT),
                Error::Request { .. } | Error::Unconfirmed(_) => {
                    (STATUS_UNKNOWN, RESOLUTION_FAILED)
                }
            };
            (status, reason, error.to_string())
        }
    };
    set_condition(
        conditions,
        INSTANCE_PROFILE_READY,
        status,
        reason,
        message,
        generation,
        now,
    );
    result.ok()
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
