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

//! Resolve the EKS settings needed to bootstrap AL2023 nodes.

mod al2023;
mod mime;

use aws_config::SdkConfig;
use aws_sdk_eks::error::SdkError;
use aws_sdk_eks::operation::describe_cluster::DescribeClusterError;
use thiserror::Error;
use tokio::sync::OnceCell;

use self::al2023::Cluster;
use super::{AWSProvider, sdk_error_message};

#[derive(Debug, Error)]
pub(super) enum LaunchTemplateError {
    #[error("{0}")]
    Invalid(&'static str),
    #[error("DescribeCluster failed: {}", sdk_error_message(.0.as_ref()))]
    DescribeCluster(#[source] Box<SdkError<DescribeClusterError>>),
}

pub(super) struct LaunchTemplates {
    eks: aws_sdk_eks::Client,
    name: Option<String>,
    cluster: OnceCell<Cluster>,
}

impl AWSProvider {
    pub(crate) fn with_cluster_name(mut self, name: Option<String>) -> Self {
        self.launch_templates.name = name;
        self.launch_templates.cluster.take();
        self
    }
}

impl LaunchTemplates {
    pub(super) fn new(config: &SdkConfig) -> Self {
        Self {
            eks: aws_sdk_eks::Client::new(config),
            name: None,
            cluster: OnceCell::new(),
        }
    }
}

#[cfg(test)]
mod tests;
