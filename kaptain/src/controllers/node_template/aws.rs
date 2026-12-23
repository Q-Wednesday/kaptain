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

mod gc;
mod status;

use std::sync::Arc;
use std::time::Duration;

use http::StatusCode;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::{Condition, Time};
use kaptain_api::v1alpha1::{AWSNodeTemplate, NodeInstance};
use kube::api::{ListParams, PostParams};
use kube::runtime::controller::Action;
use kube::runtime::finalizer::{Error as FinalizerError, Event, finalizer};
use kube::{Api, Client, Resource, ResourceExt};
use thiserror::Error;

use self::status::{DEPENDENCIES, template_status};
use crate::controllers::cluster_version::ClusterVersion;
use crate::controllers::conditions::{STATUS_TRUE, condition_status};
use crate::controllers::defaults::DRIFT_REFRESH_INTERVAL;
use crate::providers::aws::{AWSProvider, InstanceProfileError};
use crate::runtime::{CONFLICT_RETRY_INTERVAL, ErrorPolicy, Manager, RETRY_INTERVAL, Reconciler};

const FINALIZER: &str = "kaptain.sh/awsnodetemplate";
const PROFILE_GC_INTERVAL: Duration = Duration::from_secs(3 * 60);
const INSTANCE_PAGE_SIZE: u32 = 500;

impl super::NodeTemplate for AWSNodeTemplate {
    fn conditions(&self) -> &[Condition] {
        self.status
            .as_ref()
            .map_or(&[], |status| &status.conditions)
    }
}

struct Controller {
    template_api: Api<AWSNodeTemplate>,
    instance_api: Api<NodeInstance>,
    cluster_version: ClusterVersion,
    provider: Arc<AWSProvider>,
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
    #[error("a NodeInstance still references this template")]
    TemplateInUse,
    #[error("template changed during profile cleanup")]
    Stale,
}

pub(in crate::controllers) fn register(
    manager: &mut Manager,
    kube_client: Client,
    provider: Arc<AWSProvider>,
) -> Api<AWSNodeTemplate> {
    let (controller, template_store) = manager
        .controller(Controller {
            template_api: Api::all(kube_client.clone()),
            instance_api: Api::all(kube_client.clone()),
            cluster_version: ClusterVersion::new(kube_client),
            provider,
        })
        .register();

    let template_api = controller.template_api.clone();
    let refresh = controller.clone();
    manager.add(async move { refresh.cluster_version.run_refresh().await });
    manager.add_periodic(PROFILE_GC_INTERVAL, move || {
        gc::run_profile_sweep(template_store.clone(), controller.clone())
    });
    template_api
}

impl Reconciler for Controller {
    type Resource = AWSNodeTemplate;
    type Error = FinalizerError<ReconcileError>;

    fn api(&self) -> &Api<AWSNodeTemplate> {
        &self.template_api
    }

    async fn reconcile(&self, template: Arc<AWSNodeTemplate>) -> Result<Action, Self::Error> {
        let result = finalizer(&self.template_api, FINALIZER, template, |event| async {
            match event {
                Event::Apply(template) => resolve(&template, self).await,
                Event::Cleanup(template) => finalize(&template, self).await,
            }
        })
        .await;

        // Any Ok from Cleanup removes the finalizer. Requeue only outside the helper.
        match result {
            Err(FinalizerError::CleanupFailed(
                ReconcileError::ProfileInUse | ReconcileError::TemplateInUse,
            )) => Ok(Action::requeue(RETRY_INTERVAL)),
            Err(FinalizerError::CleanupFailed(ReconcileError::Stale)) => {
                Ok(Action::requeue(CONFLICT_RETRY_INTERVAL))
            }
            other => other,
        }
    }
}

impl ErrorPolicy for FinalizerError<ReconcileError> {
    fn kube_error(&self) -> Option<&kube::Error> {
        use FinalizerError::{AddFinalizer, ApplyFailed, CleanupFailed, RemoveFinalizer};

        match self {
            AddFinalizer(e)
            | RemoveFinalizer(e)
            | ApplyFailed(ReconcileError::Kubernetes(e))
            | CleanupFailed(ReconcileError::Kubernetes(e)) => Some(e),
            _ => None,
        }
    }

    fn retry_action(&self) -> Action {
        match self.kube_error() {
            Some(kube::Error::Api(status)) if status.code == StatusCode::NOT_FOUND.as_u16() => {
                Action::await_change()
            }
            Some(kube::Error::Api(status)) if status.code == StatusCode::CONFLICT.as_u16() => {
                Action::requeue(CONFLICT_RETRY_INTERVAL)
            }
            _ => Action::requeue(RETRY_INTERVAL),
        }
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
    let provider = &context.provider;
    let (subnets, security_groups, amis, profile) = tokio::join!(
        provider.resolve_subnets(&spec.subnet_selector_terms),
        provider.resolve_security_groups(&spec.security_group_selector_terms),
        provider.resolve_amis(spec, context.cluster_version.get()),
        provider.ensure_instance_profile(uid, generation, &spec.role, current),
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
    let action = Action::requeue(refresh_interval(&status.conditions, generation));
    if template.status.as_ref() == Some(&status) {
        return Ok(action);
    }

    let mut updated = template.clone();
    updated.status = Some(status);
    // Keep resourceVersion from this read: a concurrent spec change must
    // conflict instead of accepting results for a different generation.
    let saved = context
        .template_api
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
    Ok(action)
}

fn refresh_interval(conditions: &[Condition], generation: i64) -> Duration {
    // An unsupported launch family can mask a transient dependency failure in Ready.
    if DEPENDENCIES
        .iter()
        .all(|kind| condition_status(conditions, kind, Some(generation)) == STATUS_TRUE)
    {
        DRIFT_REFRESH_INTERVAL
    } else {
        RETRY_INTERVAL
    }
}

async fn finalize(
    template: &AWSNodeTemplate,
    context: &Controller,
) -> Result<Action, ReconcileError> {
    let uid = template_uid(template)?;
    ensure_unreferenced(&context.instance_api, &template.name_any()).await?;
    let mut profiles = context.provider.list_profiles(Some(uid)).await?;
    let names = profiles.take_retired(uid, &[]);
    if !names.is_empty() {
        let in_use = context.provider.associated_profiles().await?;
        gc::cleanup_profiles(template, context, names, &in_use).await?;
    }
    Ok(Action::await_change())
}

async fn ensure_unreferenced(api: &Api<NodeInstance>, name: &str) -> Result<(), ReconcileError> {
    // Check Kubernetes before touching IAM. A new or terminating NodeInstance
    // can still need the template even when no EC2 association is visible.
    let kind = AWSNodeTemplate::kind(&());
    let mut params = ListParams::default().limit(INSTANCE_PAGE_SIZE);
    loop {
        let page = api.list(&params).await?;
        if page.items.iter().any(|instance| {
            let reference = &instance.spec.template_ref;
            reference.kind == kind && reference.name == name
        }) {
            return Err(ReconcileError::TemplateInUse);
        }
        params.continue_token = page.metadata.continue_.filter(|token| !token.is_empty());
        if params.continue_token.is_none() {
            return Ok(());
        }
    }
}

#[cfg(test)]
mod tests;
