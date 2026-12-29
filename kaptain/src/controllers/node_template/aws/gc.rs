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

//! Retire unused instance profiles during periodic sweeps and template deletion.

use std::collections::HashSet;
use std::sync::Arc;

use kaptain_api::aws::v1alpha1::AWSNodeTemplate;
use kube::ResourceExt;
use kube::runtime::reflector::Store;

use super::status::INSTANCE_PROFILE_READY;
use super::{Controller, ReconcileError, template_uid};
use crate::controllers::conditions::STATUS_TRUE;
use crate::providers::aws::{InstanceProfileError, profile_name};
use crate::runtime::SharedStore;

pub(super) async fn run_profile_sweep(
    store: SharedStore<AWSNodeTemplate>,
    controller: Arc<Controller>,
) {
    let Ok(template_store) = store.ready().await else {
        tracing::warn!("Profile sweep skipped while the template cache is unavailable");
        return;
    };
    if let Err(error) = sweep_profiles(template_store, &controller).await {
        tracing::warn!(%error, "Profile sweep skipped");
    }
}

async fn sweep_profiles(
    template_store: &Store<AWSNodeTemplate>,
    context: &Controller,
) -> Result<(), InstanceProfileError> {
    let templates = template_store.state();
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
pub(super) fn protected_profiles(template: &AWSNodeTemplate) -> Option<(&str, &str, String)> {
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

pub(super) async fn cleanup_profiles(
    template: &AWSNodeTemplate,
    context: &Controller,
    names: Vec<String>,
    in_use: &HashSet<String>,
) -> Result<(), ReconcileError> {
    let uid = template_uid(template)?;
    // Discard a list that could include profiles created by a newer revision.
    let current = context
        .template_api
        .get_metadata(&template.name_any())
        .await?;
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
