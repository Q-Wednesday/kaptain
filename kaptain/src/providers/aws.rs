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

mod subnet;

use aws_config::{BehaviorVersion, SdkConfig};
use thiserror::Error;

pub use subnet::SubnetResolutionError;

/// AWS service clients shared by controllers and resource resolvers.
pub struct AwsProvider {
    ec2: aws_sdk_ec2::Client,
    ssm: aws_sdk_ssm::Client,
    iam: aws_sdk_iam::Client,
}

#[derive(Debug, Error)]
pub enum AwsConfigError {
    #[error("AWS region is missing; set AWS_REGION or configure a region in the AWS shared config")]
    MissingRegion,
}

impl AwsProvider {
    /// Load standard AWS configuration, including IRSA and EKS Pod Identity.
    ///
    /// Client construction does not verify AWS permissions.
    pub async fn load() -> Result<Self, AwsConfigError> {
        let config = aws_config::load_defaults(BehaviorVersion::latest()).await;
        Self::from_config(&config)
    }

    fn from_config(config: &SdkConfig) -> Result<Self, AwsConfigError> {
        if config.region().is_none() {
            return Err(AwsConfigError::MissingRegion);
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

impl super::Provider for AwsProvider {
    async fn run(self, client: kube::Client) {
        tracing::info!(
            cloud_provider = "aws",
            "AWS and Kubernetes clients initialized"
        );
        crate::controllers::aws_node_template::run(client, self).await;
    }
}

#[cfg(test)]
mod tests;
