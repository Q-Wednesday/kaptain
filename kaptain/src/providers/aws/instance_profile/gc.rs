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

//! Reclaim retired profiles only after verifying ownership and EC2 associations.

use std::collections::{HashMap, HashSet};

use aws_sdk_ec2::types::{IamInstanceProfileAssociation, IamInstanceProfileAssociationState};

use super::{
    AwsProvider, InstanceProfileError, PROFILE_PATH_PREFIX, owned_by, profile_path, request_error,
};

/// A single IAM listing, keyed by the exact /kaptain/{uid}/ path.
#[derive(Default)]
pub(in crate::providers::aws) struct ProfileIndex {
    by_path: HashMap<String, Vec<String>>,
}

impl ProfileIndex {
    pub(in crate::providers::aws) fn take_retired(
        &mut self,
        uid: &str,
        keep: &[&str],
    ) -> Vec<String> {
        let mut names = self.by_path.remove(&profile_path(uid)).unwrap_or_default();
        names.retain(|name| !keep.iter().any(|k| k.eq_ignore_ascii_case(name)));
        names
    }
}

impl AwsProvider {
    /// Sweep the managed prefix once, or narrow the listing to one template on deletion.
    pub(in crate::providers::aws) async fn list_profiles(
        &self,
        uid: Option<&str>,
    ) -> Result<ProfileIndex, InstanceProfileError> {
        let path = uid.map(profile_path);
        let mut profiles = self
            .iam
            .list_instance_profiles()
            .path_prefix(path.as_deref().unwrap_or(PROFILE_PATH_PREFIX))
            .into_paginator()
            .items()
            .send();
        let mut index = ProfileIndex::default();
        while let Some(result) = profiles.next().await {
            let profile = result.map_err(request_error("ListInstanceProfiles"))?;
            index
                .by_path
                .entry(profile.path)
                .or_default()
                .push(profile.instance_profile_name);
        }
        Ok(index)
    }

    /// Return false while an instance still depends on this profile.
    pub(in crate::providers::aws) async fn release_profile(
        &self,
        uid: &str,
        name: &str,
        in_use: &HashSet<String>,
    ) -> Result<bool, InstanceProfileError> {
        // ListInstanceProfiles omits tags. Always check ownership on the current object.
        let Some(profile) = self.get_profile(name).await? else {
            return Ok(true);
        };
        if !owned_by(&profile, uid) {
            return Ok(true);
        }
        if in_use.contains(profile.arn()) || in_use.contains(profile.instance_profile_id()) {
            return Ok(false);
        }
        for role in profile.roles() {
            if let Err(err) = self
                .iam
                .remove_role_from_instance_profile()
                .instance_profile_name(name)
                .role_name(role.role_name())
                .send()
                .await
                && !err
                    .as_service_error()
                    .is_some_and(|e| e.is_no_such_entity_exception())
            {
                return Err(request_error("RemoveRoleFromInstanceProfile")(err));
            }
        }
        if let Err(err) = self
            .iam
            .delete_instance_profile()
            .instance_profile_name(name)
            .send()
            .await
            && !err
                .as_service_error()
                .is_some_and(|e| e.is_no_such_entity_exception())
        {
            return Err(request_error("DeleteInstanceProfile")(err));
        }
        Ok(true)
    }

    /// EC2 association filters do not support tags. Match by ARN or ID after
    /// checking the template's ownership tag on the IAM profile.
    pub(in crate::providers::aws) async fn associated_profiles(
        &self,
    ) -> Result<HashSet<String>, InstanceProfileError> {
        let mut in_use = HashSet::new();
        let mut associations = self
            .ec2
            .describe_iam_instance_profile_associations()
            .into_paginator()
            .items()
            .send();
        while let Some(result) = associations.next().await {
            let association =
                result.map_err(request_error("DescribeIamInstanceProfileAssociations"))?;
            record_association(&mut in_use, association)?;
        }
        Ok(in_use)
    }
}

fn record_association(
    in_use: &mut HashSet<String>,
    association: IamInstanceProfileAssociation,
) -> Result<(), InstanceProfileError> {
    if association.state() == Some(&IamInstanceProfileAssociationState::Disassociated) {
        return Ok(());
    }
    let profile = association
        .iam_instance_profile
        .ok_or(InstanceProfileError::Unconfirmed(
            "EC2 returned an association without an instance profile",
        ))?;
    let arn = profile.arn.filter(|arn| !arn.is_empty());
    let id = profile.id.filter(|id| !id.is_empty());
    if arn.is_none() && id.is_none() {
        return Err(InstanceProfileError::Unconfirmed(
            "EC2 returned an unidentified instance profile",
        ));
    }
    in_use.extend(arn);
    in_use.extend(id);
    Ok(())
}

#[cfg(test)]
mod tests;
