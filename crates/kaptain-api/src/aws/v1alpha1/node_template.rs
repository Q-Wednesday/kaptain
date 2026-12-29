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

use std::collections::BTreeMap;

use k8s_openapi::api::core::v1::NodeSelectorRequirement;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::Condition;
use k8s_openapi::apimachinery::pkg::util::intstr::IntOrString;
use kube::{CustomResource, KubeSchema};
use schemars::{JsonSchema, Schema, generate::SchemaGenerator};
use serde::{Deserialize, Serialize};

/// AWS instance identity, networking, image, storage, and bootstrap inputs.
#[derive(Clone, CustomResource, Debug, Deserialize, KubeSchema, Serialize)]
#[kube(
    group = "aws.kaptain.sh",
    version = "v1alpha1",
    kind = "AWSNodeTemplate",
    plural = "awsnodetemplates",
    shortname = "awsnt",
    status = "AWSNodeTemplateStatus",
    printcolumn(
        name = "Ready",
        type_ = "string",
        json_path = r#".status.conditions[?(@.type=="Ready")].status"#
    ),
    printcolumn(
        name = "Age",
        type_ = "date",
        json_path = ".metadata.creationTimestamp"
    )
)]
#[serde(rename_all = "camelCase")]
#[x_kube(validation = (
    "!self.amiSelectorTerms.exists(t, has(t.alias)) || size(self.amiSelectorTerms) == 1",
    "an AMI alias must be the only AMI selector term"
))]
#[x_kube(validation = (
    "self.amiSelectorTerms.all(t, !has(t.alias) || (self.amiFamily == 'AL2023' && t.alias.startsWith('al2023@')) || (self.amiFamily == 'Bottlerocket' && t.alias.startsWith('bottlerocket@')))",
    "the AMI alias must match amiFamily"
))]
#[x_kube(validation = (
    "!has(self.blockDeviceMappings) || self.blockDeviceMappings.filter(b, has(b.rootVolume) && b.rootVolume).size() <= 1",
    "at most one block device may be marked as the kubelet root volume"
))]
pub struct AWSNodeTemplateSpec {
    #[schemars(length(min = 1, max = 30))]
    pub subnet_selector_terms: Vec<SubnetSelectorTerm>,
    #[schemars(length(min = 1, max = 30))]
    pub security_group_selector_terms: Vec<SecurityGroupSelectorTerm>,
    /// Name of the existing IAM role for EC2 nodes.
    #[schemars(length(min = 1, max = 64), regex(pattern = "^[a-zA-Z0-9_+=,.@-]+$"))]
    pub role: String,
    pub ami_family: AMIFamily,
    #[schemars(length(min = 1, max = 30))]
    pub ami_selector_terms: Vec<AMISelectorTerm>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[schemars(length(max = 50))]
    pub block_device_mappings: Vec<BlockDeviceMapping>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub tags: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kubelet: Option<KubeletConfiguration>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user_data: Option<String>,
}

/// Resolved dependencies and conditions for the current template specification.
#[derive(Clone, Debug, Default, Deserialize, KubeSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AWSNodeTemplateStatus {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[x_kube(merge_strategy = ListMerge::Map(vec!["id".into()]))]
    pub subnets: Vec<Subnet>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[x_kube(merge_strategy = ListMerge::Map(vec!["id".into()]))]
    pub security_groups: Vec<SecurityGroup>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[x_kube(merge_strategy = ListMerge::Map(vec!["id".into()]))]
    pub amis: Vec<AMI>,
    /// Name of the verified IAM instance profile for the current template.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instance_profile: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[x_kube(merge_strategy = ListMerge::Map(vec!["type".into()]))]
    pub conditions: Vec<Condition>,
}

/// A subnet candidate returned by EC2, including its Availability Zone.
#[derive(Clone, Debug, Deserialize, KubeSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Subnet {
    pub id: String,
    pub zone: String,
}

/// A security group candidate returned by EC2.
#[derive(Clone, Debug, Deserialize, KubeSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SecurityGroup {
    pub id: String,
    pub name: String,
}

/// An available EC2 image and the node requirements for using it.
#[derive(Clone, Debug, Deserialize, KubeSchema, PartialEq, Serialize)]
pub struct AMI {
    pub id: String,
    /// Image name returned by EC2, when available.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub requirements: Vec<NodeSelectorRequirement>,
}

#[derive(Clone, Debug, Deserialize, JsonSchema, Serialize)]
pub enum AMIFamily {
    AL2023,
    Bottlerocket,
}

/// Initial typed kubelet settings; additional fields can be added compatibly.
#[derive(Clone, Debug, Default, Deserialize, Eq, KubeSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct KubeletConfiguration {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(with = "Option<i64>", range(min = 1, max = 4_294_967_295.0))]
    pub max_pods: Option<u32>,
}

// AWS selector terms use OR across terms and AND within a term.
#[derive(Clone, Debug, Deserialize, KubeSchema, Serialize)]
#[serde(rename_all = "camelCase")]
#[x_kube(validation = (
    "(has(self.id)) || (has(self.tags) && size(self.tags) > 0)",
    "a subnet selector needs an id or nonempty tags"
))]
pub struct SubnetSelectorTerm {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(regex(pattern = "^subnet-[a-z0-9]+$"), length(max = 63))]
    pub id: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    #[schemars(length(max = 20))]
    pub tags: BTreeMap<String, String>,
}

#[derive(Clone, Debug, Deserialize, KubeSchema, Serialize)]
#[serde(rename_all = "camelCase")]
#[x_kube(validation = (
    "(has(self.id)) || (has(self.name)) || (has(self.tags) && size(self.tags) > 0)",
    "a security group selector needs an id, name, or nonempty tags"
))]
pub struct SecurityGroupSelectorTerm {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(regex(pattern = "^sg-[a-z0-9]+$"), length(max = 63))]
    pub id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(length(min = 1, max = 255))]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    #[schemars(length(max = 20))]
    pub tags: BTreeMap<String, String>,
}

/// Select an AMI by ID or use a single alias for the entire list.
#[derive(Clone, Debug, Deserialize, KubeSchema, Serialize)]
#[serde(rename_all = "camelCase")]
#[x_kube(validation = (
    "has(self.alias) != has(self.id)",
    "an AMI selector must specify exactly one of alias or id"
))]
pub struct AMISelectorTerm {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(
        regex(
            pattern = "^(al2023@(latest|v[0-9]{8})|bottlerocket@(latest|v?[0-9]+[.][0-9]+[.][0-9]+))$"
        ),
        length(max = 128)
    )]
    pub alias: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(regex(pattern = "^ami-[a-z0-9]+$"), length(max = 63))]
    pub id: Option<String>,
}

// EBS configuration with fixed GiB values or deferred disk-size expressions.
#[derive(Clone, Debug, Deserialize, Eq, KubeSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BlockDeviceMapping {
    #[schemars(length(min = 1, max = 255))]
    pub device_name: String,
    pub ebs: EBSVolume,
    #[serde(default)]
    pub root_volume: bool,
}

#[derive(Clone, Debug, Deserialize, Eq, KubeSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
#[x_kube(validation = (
    "has(self.volumeSizeGiB) || (has(self.snapshotID))",
    "volumeSizeGiB or snapshotID must be configured"
))]
pub struct EBSVolume {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub volume_type: Option<VolumeType>,
    /// Integer GiB or an expression using $VCPU and $MEMORY_GIB.
    #[serde(
        rename = "volumeSizeGiB",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(schema_with = "disk_size_schema")]
    pub volume_size_gib: Option<IntOrString>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub encrypted: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delete_on_termination: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(with = "Option<i64>", range(min = 1, max = 4_294_967_295.0))]
    pub iops: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(with = "Option<i64>", range(min = 125, max = 4_294_967_295.0))]
    pub throughput: Option<u32>,
    #[serde(rename = "kmsKeyID", default, skip_serializing_if = "Option::is_none")]
    #[schemars(length(min = 1, max = 2048))]
    pub kms_key_id: Option<String>,
    #[serde(
        rename = "snapshotID",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(regex(pattern = "^snap-[a-z0-9]+$"), length(max = 63))]
    pub snapshot_id: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum VolumeType {
    Standard,
    Gp2,
    Gp3,
    Io1,
    Io2,
    St1,
    Sc1,
}

fn disk_size_schema(generate: &mut SchemaGenerator) -> Schema {
    let mut value = IntOrString::json_schema(generate).to_value();
    value["minimum"] = serde_json::json!(1);
    value["minLength"] = serde_json::json!(1);
    value["maxLength"] = serde_json::json!(1024);
    Schema::try_from(value).expect("IntOrString schema is an object")
}
