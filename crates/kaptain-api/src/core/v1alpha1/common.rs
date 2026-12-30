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

use k8s_openapi::api::core::v1::Taint;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::Condition;
use kube::core::ListMerge;
use kube::{KubeSchema, Resource};
use schemars::{JsonSchema, Schema, generate::SchemaGenerator, json_schema};
use serde::{Deserialize, Serialize};

/// Node label set by the controller when a NodeInstance registers.
pub const LABEL_REGISTERED: &str = "kaptain.sh/registered";
pub const TAINT_UNREGISTERED: &str = "kaptain.sh/unregistered";

// k8s-openapi represents Taint.effect as a String.
pub const NO_SCHEDULE: &str = "NoSchedule";
pub const PREFER_NO_SCHEDULE: &str = "PreferNoSchedule";
pub const NO_EXECUTE: &str = "NoExecute";

/// A cluster-scoped resource identified by API group, kind, and name.
#[derive(Clone, Debug, Deserialize, KubeSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ResourceRef {
    /// API group without the version, for example `aws.kaptain.sh`.
    #[schemars(
        length(min = 1, max = 253),
        regex(pattern = r"^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$")
    )]
    pub group: String,
    #[schemars(length(min = 1, max = 63))]
    pub kind: String,
    #[schemars(length(min = 1, max = 253))]
    pub name: String,
}

impl ResourceRef {
    pub fn is_type<T: Resource<DynamicType = ()>>(&self) -> bool {
        self.group == T::group(&()) && self.kind == T::kind(&())
    }

    pub fn refers_to<T: Resource<DynamicType = ()>>(&self, name: &str) -> bool {
        self.is_type::<T>() && self.name == name
    }

    pub fn same_type_as(&self, other: &Self) -> bool {
        self.group == other.group && self.kind == other.kind
    }
}

/// A Kubernetes-style constraint. Conditions are ANDed; In values are unordered.
#[derive(Clone, Debug, Deserialize, KubeSchema, Serialize)]
#[serde(rename_all = "camelCase")]
// Separate rules keep each CEL cost estimate within budget for combined node requirements.
#[x_kube(validation = (
    "!(self.operator in ['In', 'NotIn']) || (has(self.values) && size(self.values) > 0)",
    "In and NotIn require at least one value"
))]
#[x_kube(validation = (
    "!(self.operator in ['Exists', 'DoesNotExist']) || !has(self.values) || size(self.values) == 0",
    "Exists and DoesNotExist do not accept values"
))]
#[x_kube(validation = (
    r"!(self.operator in ['Gt', 'Gte', 'Lt', 'Lte']) || (has(self.values) && size(self.values) == 1 && self.values[0].matches('^-?\\d+$') && int(self.values[0]) <= 9223372036854775807)",
    "Gt, Gte, Lt and Lte require one signed 64-bit integer"
))]
pub struct Requirement {
    #[schemars(length(min = 1, max = 317))]
    pub key: String,
    /// Numeric comparisons use Gt (>), Gte (>=), Lt (<) or Lte (<=).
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
    Gte,
    Lt,
    Lte,
}

/// Minimal status shared by the initial CRDs; controllers populate it later.
#[derive(Clone, Debug, Default, Deserialize, KubeSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ResourceStatus {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observed_generation: Option<i64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[x_kube(merge_strategy = list_map(["type"]))]
    pub conditions: Vec<Condition>,
}

fn requirement_values(_: &mut SchemaGenerator) -> Schema {
    json_schema!({
        "type": "array",
        "maxItems": 100,
        "items": {"type": "string", "maxLength": 63}
    })
}

pub(crate) fn list_map<const N: usize>(keys: [&str; N]) -> ListMerge {
    ListMerge::Map(Vec::from(keys.map(str::to_owned)))
}

pub(super) fn taint_list(generate: &mut SchemaGenerator) -> Schema {
    let mut item = Taint::json_schema(generate).to_value();
    item["properties"]["effect"]["enum"] = [NO_SCHEDULE, PREFER_NO_SCHEDULE, NO_EXECUTE].into();
    json_schema!({"type": "array", "items": item})
}

pub(super) fn nonnegative_quantity(_: &mut SchemaGenerator) -> Schema {
    json_schema!({
        "type": "string",
        "maxLength": 64,
        "pattern": "^\\+?([0-9]+(\\.[0-9]*)?|\\.[0-9]+)([eE][+-]?[0-9]+|[numkMGTPE]|[EPTGMK]i)?$"
    })
}
