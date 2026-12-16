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

use k8s_openapi::{api::core::v1::Taint, apimachinery::pkg::api::resource::Quantity};
use kube::{CustomResource, KubeSchema};
use schemars::{JsonSchema, Schema, generate::SchemaGenerator, json_schema};
use serde::{Deserialize, Serialize};

use super::common::ResourceStatus;

/// Supply constraints, shared commitment references, and lifecycle policy.
#[expect(
    clippy::duplicated_attributes,
    reason = "kube requires an explicit type for each string printer column"
)]
#[derive(Clone, CustomResource, Debug, Deserialize, KubeSchema, Serialize)]
#[kube(
    group = "kaptain.sh",
    version = "v1alpha1",
    kind = "NodePool",
    plural = "nodepools",
    shortname = "np",
    status = "ResourceStatus",
    printcolumn(
        name = "Template",
        type_ = "string",
        json_path = ".spec.templateRef.name"
    ),
    printcolumn(
        name = "Commitment",
        type_ = "string",
        json_path = ".spec.commitmentRefs[0].name",
        description = "Name of the referenced commitment, if any"
    ),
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
pub struct NodePoolSpec {
    pub template_ref: ResourceRef,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[schemars(length(max = 100))]
    #[x_kube(merge_strategy = ListMerge::Map(vec!["kind".into(), "name".into()]))]
    pub commitment_refs: Vec<ResourceRef>,
    #[serde(default)]
    pub priority: i32,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[schemars(length(max = 100))]
    pub requirements: Vec<Requirement>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node: Option<NodeProperties>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limits: Option<PoolLimits>,
    #[serde(rename = "reuseTTL", default = "default_reuse_ttl")]
    #[schemars(schema_with = "nonnegative_duration")]
    pub reuse_ttl: String,
    #[serde(default = "default_consolidate_after")]
    #[schemars(schema_with = "nonnegative_duration")]
    pub consolidate_after: String,
    #[serde(default)]
    pub coordinated_disruption: bool,
    /// Omitted defaults to Empty; an explicit empty array disables automation.
    #[serde(default = "default_disruption_rules")]
    #[schemars(length(max = 100))]
    pub disruption_rules: Vec<DisruptionRule>,
    #[serde(default)]
    pub lifecycle: PoolLifecycle,
}

/// A cluster-scoped KAPTAIN resource reference identified by kind and name.
#[derive(Clone, Debug, Deserialize, KubeSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ResourceRef {
    #[schemars(length(min = 1, max = 63))]
    pub kind: String,
    #[schemars(length(min = 1, max = 253))]
    pub name: String,
}

/// A Kubernetes-style constraint. Conditions are ANDed; In values are unordered.
#[derive(Clone, Debug, Deserialize, KubeSchema, Serialize)]
#[serde(rename_all = "camelCase")]
#[x_kube(validation = (
    "self.operator in ['In', 'NotIn'] ? (has(self.values) && size(self.values) > 0) : self.operator in ['Exists', 'DoesNotExist'] ? (!has(self.values) || size(self.values) == 0) : (has(self.values) && size(self.values) == 1 && self.values[0].matches('^-?[0-9]+$') && int(self.values[0]) == int(self.values[0]))",
    "values must match the operator; Gt and Lt require one signed 64-bit integer"
))]
pub struct Requirement {
    #[schemars(length(min = 1, max = 317))]
    pub key: String,
    pub operator: RequirementOperator,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[schemars(schema_with = "requirement_values")]
    #[x_kube(merge_strategy = ListMerge::Set)]
    pub values: Vec<String>,
}

#[derive(Clone, Debug, Deserialize, JsonSchema, Serialize)]
pub enum RequirementOperator {
    In,
    NotIn,
    Exists,
    DoesNotExist,
    Gt,
    Lt,
}

/// Labels and taints copied to provisioned nodes.
#[derive(Clone, Debug, Default, Deserialize, KubeSchema, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct NodeProperties {
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub labels: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub taints: Vec<Taint>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub startup_taints: Vec<Taint>,
}

/// Totals include all unreleased instances, including stopped instances.
#[derive(Clone, Debug, Default, Deserialize, KubeSchema, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PoolLimits {
    // Kubernetes ignores uint32 formats; use a bounded int64 schema for unsigned fields.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(with = "Option<i64>", range(min = 0, max = 4_294_967_295.0))]
    pub nodes: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(schema_with = "nonnegative_quantity")]
    pub cpu: Option<Quantity>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(schema_with = "nonnegative_quantity")]
    pub memory: Option<Quantity>,
}

/// Rolling starts and older still-in-progress nodes consume the same budget.
#[derive(Clone, Debug, Deserialize, KubeSchema, Serialize)]
#[serde(rename_all = "camelCase")]
#[x_kube(validation = (
    "has(self.schedule) == has(self.duration)",
    "schedule and duration must be supplied together"
))]
pub struct DisruptionRule {
    #[schemars(length(min = 1, max = 3))]
    #[x_kube(merge_strategy = ListMerge::Set)]
    pub reasons: Vec<DisruptionReason>,
    #[schemars(with = "i64", range(min = 0, max = 4_294_967_295.0))]
    pub node_budget: u32,
    #[schemars(schema_with = "positive_duration")]
    pub window: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(length(min = 1, max = 256), regex(pattern = r"^\S+(\s+\S+){4}$"))]
    pub schedule: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(schema_with = "positive_duration")]
    pub duration: Option<String>,
    /// IANA timezone; omitted uses UTC. Resolution is a controller responsibility.
    #[serde(default = "default_time_zone")]
    #[schemars(length(min = 1, max = 128))]
    pub time_zone: String,
}

#[derive(Clone, Debug, Deserialize, JsonSchema, Serialize)]
pub enum DisruptionReason {
    Empty,
    Drifted,
    Cheaper,
}

#[derive(Clone, Debug, Default, Deserialize, JsonSchema, Serialize)]
pub enum PoolLifecycle {
    #[default]
    Active,
    Retiring,
}

fn default_reuse_ttl() -> String {
    "0s".into()
}

fn requirement_values(_: &mut SchemaGenerator) -> Schema {
    json_schema!({
        "type": "array",
        "maxItems": 100,
        "items": {"type": "string", "maxLength": 63}
    })
}

fn default_consolidate_after() -> String {
    "5m".into()
}

fn default_time_zone() -> String {
    "UTC".into()
}

fn default_disruption_rules() -> Vec<DisruptionRule> {
    vec![DisruptionRule {
        reasons: vec![DisruptionReason::Empty],
        node_budget: 1,
        window: "5m".into(),
        schedule: None,
        duration: None,
        time_zone: default_time_zone(),
    }]
}

fn nonnegative_duration(_: &mut SchemaGenerator) -> Schema {
    json_schema!({
        "type": "string",
        "maxLength": 64,
        "pattern": "^([0-9]+(\\.[0-9]+)?(h|m|s|ms|us|ns))+$",
        "x-kubernetes-validations": [{
            "rule": "duration(self) >= duration('0s')",
            "message": "duration must be nonnegative"
        }]
    })
}

fn positive_duration(generate: &mut SchemaGenerator) -> Schema {
    let mut value = nonnegative_duration(generate).to_value();
    value["x-kubernetes-validations"][0] = serde_json::json!({
        "rule": "duration(self) > duration('0s')",
        "message": "duration must be positive"
    });
    Schema::try_from(value).expect("duration schema is an object")
}

fn nonnegative_quantity(_: &mut SchemaGenerator) -> Schema {
    json_schema!({
        "type": "string",
        "maxLength": 64,
        "pattern": "^\\+?([0-9]+(\\.[0-9]*)?|\\.[0-9]+)([eE][+-]?[0-9]+|[numkMGTPE]|[EPTGMK]i)?$"
    })
}
