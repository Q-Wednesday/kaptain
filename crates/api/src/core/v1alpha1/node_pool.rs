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
use std::time::Duration;

use k8s_openapi::api::core::v1::Taint;
use k8s_openapi::apimachinery::pkg::api::resource::Quantity;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::{Condition, Time};
use kube::{CustomResource, KubeSchema};
use schemars::{JsonSchema, Schema, generate::SchemaGenerator};
use serde::{Deserialize, Serialize};

pub use super::common::{Requirement, RequirementOperator, ResourceRef};
use super::common::{list_map, nonnegative_quantity, taint_list};

const DEFAULT_NODE_BUDGET: u32 = 1;
const DEFAULT_DISRUPTION_WINDOW: Duration = Duration::from_mins(5);
const DEFAULT_TIME_ZONE: &str = "UTC";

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
    status = "NodePoolStatus",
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
    #[x_kube(merge_strategy = list_map(["group", "kind", "name"]))]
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
    #[serde(rename = "reuseTTL", default, with = "duration")]
    #[schemars(with = "String", length(max = duration::MAX_LEN), regex(pattern = duration::PATTERN))]
    #[x_kube(validation = duration::NONNEGATIVE)]
    pub reuse_ttl: Duration,
    #[serde(default = "default_consolidate_after", with = "duration")]
    #[schemars(with = "String", length(max = duration::MAX_LEN), regex(pattern = duration::PATTERN))]
    #[x_kube(validation = duration::NONNEGATIVE)]
    pub consolidate_after: Duration,
    #[serde(default)]
    pub coordinated_disruption: bool,
    /// Omitted defaults to Empty; an explicit empty array disables automation.
    #[serde(default = "default_disruption_rules")]
    #[schemars(length(max = 100))]
    pub disruption_rules: Vec<DisruptionRule>,
    #[serde(default)]
    pub lifecycle: PoolLifecycle,
}

/// NodePool readiness and disruptions that count against rolling budgets.
#[derive(Clone, Debug, Default, Deserialize, KubeSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct NodePoolStatus {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observed_generation: Option<i64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[x_kube(merge_strategy = list_map(["type"]))]
    pub conditions: Vec<Condition>,
    /// Includes in-progress disruptions and completed ones still within a rule's window.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[x_kube(merge_strategy = list_map(["providerID", "startedAt"]))]
    pub disruptions: Vec<DisruptionRecord>,
}

/// One disruption of a NodeInstance, counted once across retries.
#[derive(Clone, Debug, Deserialize, KubeSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DisruptionRecord {
    /// Provider ID from NodeInstance.status.providerID.
    #[serde(rename = "providerID")]
    #[schemars(length(min = 1))]
    pub provider_id: String,
    pub reason: DisruptionReason,
    /// Original start time, preserved across retries.
    pub started_at: Time,
}

/// Labels and taints copied to provisioned nodes.
#[derive(Clone, Debug, Default, Deserialize, KubeSchema, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct NodeProperties {
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    #[x_kube(validation = (
        "self.all(key, !key.startsWith('kaptain.sh/') && !key.contains('.kaptain.sh/'))",
        "Labels under kaptain.sh and its subdomains are reserved. Use spec.requirements for placement constraints"
    ))]
    pub labels: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[schemars(schema_with = "pool_taint_list")]
    #[x_kube(merge_strategy = list_map(["key", "effect"]))]
    pub taints: Vec<Taint>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[schemars(schema_with = "pool_taint_list")]
    #[x_kube(merge_strategy = list_map(["key", "effect"]))]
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
    /// All enables every reason, including ones added later, and must be the only entry.
    #[schemars(length(min = 1, max = 4))]
    #[x_kube(
        merge_strategy = ListMerge::Set,
        validation = ("!('All' in self) || size(self) == 1", "All cannot be combined with other reasons")
    )]
    pub reasons: Vec<DisruptionRuleReason>,
    #[schemars(with = "i64", range(min = 0, max = 4_294_967_295.0))]
    pub node_budget: u32,
    #[serde(with = "duration")]
    #[schemars(with = "String", length(max = duration::MAX_LEN), regex(pattern = duration::PATTERN))]
    #[x_kube(validation = duration::POSITIVE)]
    pub window: Duration,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(length(min = 1, max = 256), regex(pattern = r"^\S+(\s+\S+){4}$"))]
    pub schedule: Option<String>,
    #[serde(
        default,
        with = "duration::optional",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(with = "String", length(max = duration::MAX_LEN), regex(pattern = duration::PATTERN))]
    #[x_kube(validation = duration::POSITIVE)]
    pub duration: Option<Duration>,
    /// IANA timezone; omitted uses UTC. Resolution is a controller responsibility.
    #[serde(default = "default_time_zone")]
    #[schemars(length(min = 1, max = 128))]
    pub time_zone: String,
}

impl Default for DisruptionRule {
    fn default() -> Self {
        Self {
            reasons: vec![DisruptionRuleReason::Empty],
            node_budget: DEFAULT_NODE_BUDGET,
            window: DEFAULT_DISRUPTION_WINDOW,
            schedule: None,
            duration: None,
            time_zone: default_time_zone(),
        }
    }
}

impl DisruptionRule {
    pub fn applies_to(&self, reason: DisruptionReason) -> bool {
        self.reasons
            .iter()
            .any(|r| *r == DisruptionRuleReason::All || *r == reason.into())
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, JsonSchema, PartialEq, Serialize)]
pub enum DisruptionReason {
    Empty,
    Drifted,
    Cheaper,
    /// Pool lifecycle is Retiring; migrate workloads onto Active pools before deleting nodes.
    Retiring,
}

// Kept separate from DisruptionReason so a DisruptionRecord cannot store All.
#[derive(Clone, Copy, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
pub enum DisruptionRuleReason {
    All,
    Empty,
    Drifted,
    Cheaper,
    /// Enables controlled migration of nodes belonging to a Retiring pool.
    Retiring,
}

impl From<DisruptionReason> for DisruptionRuleReason {
    fn from(reason: DisruptionReason) -> Self {
        match reason {
            DisruptionReason::Empty => Self::Empty,
            DisruptionReason::Drifted => Self::Drifted,
            DisruptionReason::Cheaper => Self::Cheaper,
            DisruptionReason::Retiring => Self::Retiring,
        }
    }
}

/// Lifecycle state controlling provisioning and retirement for a NodePool.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
pub enum PoolLifecycle {
    /// Normal operation: accepts new provisioning and configured voluntary disruptions.
    #[default]
    Active,
    /// Stops provisioning and applies `kaptain.sh/retiring:NoSchedule`.
    /// Only `Retiring` or `All` rules can remove nodes, including empty ones.
    Retiring,
}

fn default_consolidate_after() -> Duration {
    Duration::from_mins(5)
}

fn default_time_zone() -> String {
    DEFAULT_TIME_ZONE.to_owned()
}

fn default_disruption_rules() -> Vec<DisruptionRule> {
    vec![DisruptionRule::default()]
}

fn pool_taint_list(generate: &mut SchemaGenerator) -> Schema {
    let mut list = taint_list(generate).to_value();
    // Match the reserved domains skipped by the NodeInstance controller.
    list["items"]["properties"]["key"]["not"] = serde_json::json!({
        "pattern": "^kaptain[.]sh/|(^|[.])(kubernetes|k8s)[.]io/"
    });
    Schema::try_from(list).expect("taint list schema is an object")
}

/// Keep Kubernetes duration strings on the wire and use unsigned durations in the controller.
mod duration {
    use std::time::Duration;

    use k8s_openapi::jiff::fmt::friendly::{Designator, Spacing, SpanPrinter};
    use kube::core::Duration as KubeDuration;
    use serde::{Deserialize, Deserializer, Serializer, de};

    pub(super) const MAX_LEN: usize = 64;
    pub(super) const PATTERN: &str = r"^([0-9]+(\.[0-9]+)?(h|m|s|ms|us|ns))+$";
    pub(super) const NONNEGATIVE: (&str, &str) = (
        "duration(self) >= duration('0s')",
        "duration must be nonnegative",
    );
    pub(super) const POSITIVE: (&str, &str) = (
        "duration(self) > duration('0s')",
        "duration must be positive",
    );

    // Compact ASCII units keep defaults like 5m and microseconds like 1us valid in the CRD.
    const PRINTER: SpanPrinter = SpanPrinter::new()
        .designator(Designator::HumanTime)
        .spacing(Spacing::None);

    fn checked<E: de::Error>(value: KubeDuration) -> Result<Duration, E> {
        if value.is_negative() {
            return Err(E::custom("duration must be nonnegative"));
        }
        Ok(value.into())
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Duration, D::Error> {
        checked(KubeDuration::deserialize(deserializer)?)
    }

    pub(super) fn serialize<S: Serializer>(
        value: &Duration,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&PRINTER.unsigned_duration_to_string(value))
    }

    pub(super) mod optional {
        use std::time::Duration;

        use serde::{Deserialize, Deserializer, Serialize, Serializer};

        use super::{KubeDuration, PRINTER, checked};

        pub fn deserialize<'de, D: Deserializer<'de>>(
            deserializer: D,
        ) -> Result<Option<Duration>, D::Error> {
            Option::<KubeDuration>::deserialize(deserializer)?
                .map(checked)
                .transpose()
        }

        pub fn serialize<S: Serializer>(
            value: &Option<Duration>,
            serializer: S,
        ) -> Result<S::Ok, S::Error> {
            value
                .as_ref()
                .map(|d| PRINTER.unsigned_duration_to_string(d))
                .serialize(serializer)
        }
    }
}
