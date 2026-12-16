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

//! Shared AWS clients using the SDK's refreshable default credentials chain.

mod ami;
mod instance_profile;
mod security_group;
mod subnet;

use std::collections::{BTreeMap, HashMap};

use aws_config::{BehaviorVersion, SdkConfig};
use aws_sdk_ec2::error::ProvideErrorMetadata;
use aws_sdk_ec2::types::Filter;
use thiserror::Error;

pub(crate) use ami::AMIResolutionError;
pub(crate) use instance_profile::{InstanceProfileError, profile_name};
pub(crate) use security_group::SecurityGroupResolutionError;
pub(crate) use subnet::SubnetResolutionError;

use crate::providers::instance_type::HourlyPrice;

/// Prices for one AWS region, keyed by EC2 instance type name.
#[expect(dead_code, reason = "pending AWS price discovery")]
type Pricing = HashMap<String, InstancePrice>;

#[expect(dead_code, reason = "pending AWS price discovery")]
#[derive(Debug, Default)]
struct InstancePrice {
    on_demand: Option<HourlyPrice>,
    /// Spot quotes keyed by Availability Zone.
    spot: HashMap<String, HourlyPrice>,
}

fn add_tag_filters(
    filters: &mut Vec<Filter>,
    tags: &BTreeMap<String, String>,
) -> Result<(), &'static str> {
    for (key, value) in tags {
        if key.is_empty() {
            return Err("tag keys must not be empty");
        }
        // Keep a distinct filter per key, even for "*". Repeated tag-key
        // filters can collapse into one and lose the selector's AND semantics.
        filters.push(
            Filter::builder()
                .name(format!("tag:{key}"))
                .values(value)
                .build(),
        );
    }
    Ok(())
}

fn sdk_error_message(error: &(impl std::error::Error + ProvideErrorMetadata)) -> String {
    if let Some(code) = error.code() {
        return match error.message() {
            Some(message) => format!("{code}: {message}"),
            None => code.to_owned(),
        };
    }
    // Traverse Display messages without dumping raw HTTP responses or headers.
    let mut message = error.to_string();
    let mut source = error.source();
    while let Some(cause) = source {
        message.push_str(": ");
        message.push_str(&cause.to_string());
        source = cause.source();
    }
    message
}

/// AWS service clients shared by controllers and resource resolvers.
pub struct AWSProvider {
    ec2: aws_sdk_ec2::Client,
    ssm: aws_sdk_ssm::Client,
    iam: aws_sdk_iam::Client,
}

#[derive(Debug, Error)]
pub enum AWSConfigError {
    #[error("AWS region is missing; set AWS_REGION or configure a region in the AWS shared config")]
    MissingRegion,
}

impl AWSProvider {
    /// Load standard AWS configuration, including IRSA and EKS Pod Identity.
    ///
    /// Client construction does not verify AWS permissions.
    pub async fn load() -> Result<Self, AWSConfigError> {
        let config = aws_config::load_defaults(BehaviorVersion::latest()).await;
        Self::from_config(&config)
    }

    fn from_config(config: &SdkConfig) -> Result<Self, AWSConfigError> {
        if config.region().is_none() {
            return Err(AWSConfigError::MissingRegion);
        }
        Ok(Self {
            ec2: aws_sdk_ec2::Client::new(config),
            ssm: aws_sdk_ssm::Client::new(config),
            iam: aws_sdk_iam::Client::new(config),
        })
    }

    pub fn ec2(&self) -> &aws_sdk_ec2::Client {
        &self.ec2
    }

    pub fn ssm(&self) -> &aws_sdk_ssm::Client {
        &self.ssm
    }

    pub fn iam(&self) -> &aws_sdk_iam::Client {
        &self.iam
    }
}

#[cfg(test)]
mod tests;
