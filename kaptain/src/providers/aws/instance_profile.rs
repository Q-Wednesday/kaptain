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

//! Manage IAM instance profiles for AWSNodeTemplate roles.

mod gc;

use aws_sdk_iam::error::ProvideErrorMetadata;
use aws_sdk_iam::types::{InstanceProfile, Tag};
use thiserror::Error;

use super::{AWSProvider, sdk_error_message};

const PROFILE_PATH_PREFIX: &str = "/kaptain/";
const OWNER_TAG: &str = "kaptain.sh/awsnodetemplate-uid";

#[derive(Debug, Error)]
pub(super) enum InstanceProfileError {
    #[error("IAM role {0} does not exist")]
    RoleNotFound(String),
    #[error("IAM instance profile {0} has a different owner or role")]
    Conflict(String),
    #[error("{0}")]
    Unconfirmed(&'static str),
    #[error("{operation} failed: {message}")]
    Request {
        operation: &'static str,
        message: String,
        #[source]
        source: Box<dyn std::error::Error + Send + Sync>,
    },
}

fn request_error<E>(operation: &'static str) -> impl FnOnce(E) -> InstanceProfileError
where
    E: std::error::Error + ProvideErrorMetadata + Send + Sync + 'static,
{
    move |error| InstanceProfileError::Request {
        operation,
        message: sdk_error_message(&error),
        source: Box::new(error),
    }
}

/// Retries of one revision share a name. Switching A -> B -> A must not revive
/// the first A profile while a previous sweep may still be deleting it.
pub(super) fn profile_name(uid: &str, generation: i64) -> String {
    format!("kaptain-g{generation}-{uid}")
}

fn profile_path(uid: &str) -> String {
    format!("{PROFILE_PATH_PREFIX}{uid}/")
}

fn owned_by(profile: &InstanceProfile, uid: &str) -> bool {
    profile.path() == profile_path(uid)
        && profile
            .tags()
            .iter()
            .any(|tag| tag.key() == OWNER_TAG && tag.value() == uid)
}

fn matches_role(profile: &InstanceProfile, uid: &str, role: &str) -> bool {
    owned_by(profile, uid)
        && matches!(profile.roles(), [bound] if bound.role_name().eq_ignore_ascii_case(role))
}

impl AWSProvider {
    async fn get_profile(
        &self,
        name: &str,
    ) -> Result<Option<InstanceProfile>, InstanceProfileError> {
        match self
            .iam
            .get_instance_profile()
            .instance_profile_name(name)
            .send()
            .await
        {
            Ok(output) => {
                output
                    .instance_profile
                    .map(Some)
                    .ok_or(InstanceProfileError::Unconfirmed(
                        "GetInstanceProfile returned no profile",
                    ))
            }
            Err(err)
                if err
                    .as_service_error()
                    .is_some_and(|e| e.is_no_such_entity_exception()) =>
            {
                Ok(None)
            }
            Err(err) => Err(request_error("GetInstanceProfile")(err)),
        }
    }

    /// Use the last published profile when it still belongs to this template and role.
    pub(super) async fn ensure_instance_profile(
        &self,
        uid: &str,
        generation: i64,
        role: &str,
        current: Option<&str>,
    ) -> Result<String, InstanceProfileError> {
        let name = profile_name(uid, generation);
        // Only reuse an older generation if its binding still matches. Never rebind it.
        if let Some(previous) = current.filter(|n| !n.eq_ignore_ascii_case(&name))
            && let Some(profile) = self.get_profile(previous).await?
            && matches_role(&profile, uid, role)
        {
            return Ok(profile.instance_profile_name);
        }

        let existing = self.get_profile(&name).await?;
        // An interrupted reconcile can leave an empty profile behind.
        if existing
            .as_ref()
            .is_none_or(|p| p.roles().is_empty() && owned_by(p, uid))
        {
            self.check_role(role).await?;
        }
        let profile = match existing {
            Some(profile) => profile,
            None => self.create_profile(&name, uid).await?,
        };
        if matches_role(&profile, uid, role) {
            return Ok(profile.instance_profile_name);
        }
        if !owned_by(&profile, uid) || !profile.roles().is_empty() {
            return Err(InstanceProfileError::Conflict(name));
        }
        self.iam
            .add_role_to_instance_profile()
            .instance_profile_name(&name)
            .role_name(role)
            .send()
            .await
            .map_err(request_error("AddRoleToInstanceProfile"))?;

        // IAM is eventually consistent. Publish only a confirmed association.
        match self.get_profile(&name).await? {
            Some(profile) if matches_role(&profile, uid, role) => Ok(profile.instance_profile_name),
            _ => Err(InstanceProfileError::Unconfirmed(
                "Waiting for IAM role attachment",
            )),
        }
    }

    async fn check_role(&self, role: &str) -> Result<(), InstanceProfileError> {
        match self.iam.get_role().role_name(role).send().await {
            Ok(_) => Ok(()),
            Err(err)
                if err
                    .as_service_error()
                    .is_some_and(|e| e.is_no_such_entity_exception()) =>
            {
                Err(InstanceProfileError::RoleNotFound(role.into()))
            }
            Err(err) => Err(request_error("GetRole")(err)),
        }
    }

    async fn create_profile(
        &self,
        name: &str,
        uid: &str,
    ) -> Result<InstanceProfile, InstanceProfileError> {
        let owner = Tag::builder()
            .key(OWNER_TAG)
            .value(uid)
            .build()
            .map_err(|_| InstanceProfileError::Unconfirmed("Cannot build profile owner tag"))?;
        let result = self
            .iam
            .create_instance_profile()
            .instance_profile_name(name)
            .path(profile_path(uid))
            .tags(owner)
            .send()
            .await;
        match result {
            Ok(output) => output
                .instance_profile
                .ok_or(InstanceProfileError::Unconfirmed(
                    "CreateInstanceProfile returned no profile",
                )),
            Err(err)
                if err
                    .as_service_error()
                    .is_some_and(|e| e.is_entity_already_exists_exception()) =>
            {
                self.get_profile(name)
                    .await?
                    .ok_or(InstanceProfileError::Unconfirmed(
                        "Waiting for IAM instance profile creation",
                    ))
            }
            Err(err) => Err(request_error("CreateInstanceProfile")(err)),
        }
    }
}

#[cfg(test)]
mod tests;
