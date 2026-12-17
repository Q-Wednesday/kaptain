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

//! Resolve security group selectors through the shared EC2 client.

use std::collections::BTreeMap;

use aws_sdk_ec2::error::SdkError;
use aws_sdk_ec2::operation::describe_security_groups::DescribeSecurityGroupsError;
use aws_sdk_ec2::types::Filter;
use kaptain_api::v1alpha1::aws_node_template::{SecurityGroup, SecurityGroupSelectorTerm};
use thiserror::Error;

use super::{AWSProvider, add_tag_filters, filter, sdk_error_message};

const SECURITY_GROUP_PAGE_SIZE: i32 = 500;

/// Invalid selectors, EC2 request failures, or incomplete security group metadata.
#[derive(Debug, Error)]
pub(crate) enum SecurityGroupResolutionError {
    #[error("invalid security group selector: {0}")]
    InvalidSelector(&'static str),
    #[error("failed to describe EC2 security groups: {}", sdk_error_message(.0.as_ref()))]
    DescribeSecurityGroups(#[source] Box<SdkError<DescribeSecurityGroupsError>>),
    #[error("EC2 returned a security group without {0}")]
    InvalidResponse(&'static str),
}

impl AWSProvider {
    /// Resolve the union of selector terms, sorted and deduplicated by ID.
    ///
    /// ID, name, and tags within a term are ANDed. Name matches the EC2 group
    /// name, not the Name tag. A tag value of `*` matches any value for that key;
    /// other values retain EC2's native wildcard semantics.
    ///
    /// # Errors
    /// Returns an error for invalid selectors, failed EC2 requests, or results
    /// missing an ID or name. No matches returns an empty list.
    pub(crate) async fn resolve_security_groups(
        &self,
        terms: &[SecurityGroupSelectorTerm],
    ) -> Result<Vec<SecurityGroup>, SecurityGroupResolutionError> {
        if terms.is_empty() {
            return Err(SecurityGroupResolutionError::InvalidSelector(
                "at least one term is required",
            ));
        }
        let filter_sets = terms.iter().map(filters).collect::<Result<Vec<_>, _>>()?;
        let mut groups = BTreeMap::new();
        for filters in filter_sets {
            let mut results = self
                .ec2
                .describe_security_groups()
                .set_filters(Some(filters))
                .into_paginator()
                .page_size(SECURITY_GROUP_PAGE_SIZE)
                .items()
                .send();
            while let Some(result) = results.next().await {
                let group = result.map_err(|error| {
                    SecurityGroupResolutionError::DescribeSecurityGroups(Box::new(error))
                })?;
                let id = group
                    .group_id
                    .filter(|id| !id.is_empty())
                    .ok_or(SecurityGroupResolutionError::InvalidResponse("an ID"))?;
                let name = group
                    .group_name
                    .filter(|name| !name.is_empty())
                    .ok_or(SecurityGroupResolutionError::InvalidResponse("a name"))?;
                groups.insert(id.clone(), SecurityGroup { id, name });
            }
        }
        Ok(groups.into_values().collect())
    }
}

fn filters(term: &SecurityGroupSelectorTerm) -> Result<Vec<Filter>, SecurityGroupResolutionError> {
    if term.id.is_none() && term.name.is_none() && term.tags.is_empty() {
        return Err(SecurityGroupResolutionError::InvalidSelector(
            "each term needs an ID, name, or nonempty tags",
        ));
    }
    let mut filters = Vec::new();
    for (key, value) in [
        (filter::GROUP_ID, &term.id),
        (filter::GROUP_NAME, &term.name),
    ] {
        if let Some(value) = value {
            if value.is_empty() {
                return Err(SecurityGroupResolutionError::InvalidSelector(
                    "security group IDs and names must not be empty",
                ));
            }
            filters.push(Filter::builder().name(key).values(value).build());
        }
    }
    add_tag_filters(&mut filters, &term.tags)
        .map_err(SecurityGroupResolutionError::InvalidSelector)?;
    Ok(filters)
}

#[cfg(test)]
mod tests;
