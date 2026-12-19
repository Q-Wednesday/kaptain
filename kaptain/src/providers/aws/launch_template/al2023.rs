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

//! Render the nodeadm configuration used by EKS AL2023 images.

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use kaptain_api::v1alpha1::NodeInstance;
use kube::ResourceExt;
use serde::Serialize;
use serde_json::json;

use super::LaunchTemplateError::{self, Invalid};
use super::{LaunchTemplates, mime};
use crate::labels::{KAPTAIN_LABEL_PREFIX, LABEL_CAPACITY_TYPE, LABEL_NODE_POOL};
use crate::providers::instance_type::CapacityType;

const API_VERSION: &str = "node.eks.aws/v1alpha1";
const KIND: &str = "NodeConfig";

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Cluster {
    pub(super) name: String,
    api_server_endpoint: String,
    certificate_authority: String,
    cidr: String,
}

impl LaunchTemplates {
    #[expect(dead_code, reason = "called during EC2 launch template creation")]
    pub(super) async fn describe_cluster(&self) -> Result<Cluster, LaunchTemplateError> {
        let name = self
            .name
            .as_deref()
            .filter(|s| !s.is_empty())
            .ok_or(Invalid(
                "clusterName is required to describe the EKS cluster",
            ))?;
        let result = self
            .eks
            .describe_cluster()
            .name(name)
            .send()
            .await
            .map_err(|e| LaunchTemplateError::DescribeCluster(Box::new(e)))?;
        let eks = result
            .cluster()
            .ok_or(Invalid("DescribeCluster returned no cluster"))?;
        Cluster::from_eks(eks)
    }
}

impl Cluster {
    pub(super) fn from_eks(eks: &aws_sdk_eks::types::Cluster) -> Result<Self, LaunchTemplateError> {
        let network = eks
            .kubernetes_network_config()
            .ok_or(Invalid("missing EKS Kubernetes network configuration"))?;
        let cidr = network
            .service_ipv4_cidr()
            .or_else(|| network.service_ipv6_cidr());
        let cluster = Self {
            name: eks.name().unwrap_or_default().into(),
            api_server_endpoint: eks.endpoint().unwrap_or_default().into(),
            certificate_authority: eks
                .certificate_authority()
                .and_then(|ca| ca.data())
                .unwrap_or_default()
                .into(),
            cidr: cidr.unwrap_or_default().into(),
        };
        if cluster.name.is_empty()
            || !cluster.api_server_endpoint.starts_with("https://")
            || cluster.cidr.is_empty()
            || cluster.certificate_authority.is_empty()
            || STANDARD.decode(&cluster.certificate_authority).is_err()
        {
            return Err(Invalid("invalid EKS cluster settings for AL2023"));
        }
        Ok(cluster)
    }

    #[cfg_attr(not(test), expect(dead_code, reason = "called by the launch planner"))]
    pub(super) fn user_data(
        &self,
        instance: &NodeInstance,
        capacity: CapacityType,
        max_pods: i64,
        script: Option<&str>,
    ) -> Result<String, LaunchTemplateError> {
        let mut labels = instance.labels().clone();
        labels.retain(|key, _| allowed_label(key));
        labels.insert(LABEL_CAPACITY_TYPE.into(), capacity.as_str().into());
        let labels = labels
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect::<Vec<_>>();
        let mut flags = vec![format!("--node-labels={}", labels.join(","))];
        let mut taints = instance
            .spec
            .taints
            .iter()
            .chain(&instance.spec.startup_taints)
            .map(|t| {
                format!(
                    "{}={}:{}",
                    t.key,
                    t.value.as_deref().unwrap_or_default(),
                    t.effect
                )
            })
            .collect::<Vec<_>>();
        if !taints.is_empty() {
            taints.sort_unstable();
            taints.dedup();
            flags.push(format!("--register-with-taints={}", taints.join(",")));
        }
        let config = json!({
            "apiVersion": API_VERSION,
            "kind": KIND,
            "spec": {
                "cluster": self,
                "kubelet": {"config": {"maxPods": max_pods}, "flags": flags}
            }
        });
        mime::render(&config, script)
    }
}

fn allowed_label(key: &str) -> bool {
    if key.starts_with(KAPTAIN_LABEL_PREFIX) {
        return key == LABEL_NODE_POOL;
    }
    let Some((domain, _)) = key.split_once('/') else {
        return true;
    };
    !matches!(domain, "kubernetes.io" | "k8s.io")
        && !domain.ends_with(".kubernetes.io")
        && !domain.ends_with(".k8s.io")
}
