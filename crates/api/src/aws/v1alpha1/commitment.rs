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

use k8s_openapi::apimachinery::pkg::apis::meta::v1::Time;
use kube::{CustomResource, KubeSchema};
use schemars::{JsonSchema, Schema, generate::SchemaGenerator, json_schema};
use serde::{Deserialize, Serialize};

use crate::core::v1alpha1::common::ResourceStatus;

/// Exactly one AWS commitment variant with a shared expiration time.
#[derive(Clone, CustomResource, Debug, Deserialize, KubeSchema, Serialize)]
#[kube(
    group = "aws.kaptain.sh",
    version = "v1alpha1",
    kind = "AWSCommitment",
    plural = "awscommitments",
    shortname = "awscom",
    status = "ResourceStatus"
)]
#[serde(rename_all = "camelCase")]
#[x_kube(validation = (
    "((has(self.computeSavingsPlan) && self.computeSavingsPlan != null) ? 1 : 0) + ((has(self.ec2InstanceSavingsPlan) && self.ec2InstanceSavingsPlan != null) ? 1 : 0) + ((has(self.reservedInstance) && self.reservedInstance != null) ? 1 : 0) == 1",
    "exactly one commitment variant must be configured"
))]
pub struct AWSCommitmentSpec {
    pub expires_at: Time,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compute_savings_plan: Option<ComputeSavingsPlan>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ec2_instance_savings_plan: Option<EC2InstanceSavingsPlan>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reserved_instance: Option<ReservedInstance>,
}

/// USD/hour consumed at the matching public Savings Plans rates.
#[derive(Clone, Debug, Deserialize, KubeSchema, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ComputeSavingsPlan {
    #[schemars(schema_with = "positive_decimal")]
    pub hourly_commitment: String,
    /// Maximum excess over hourlyCommitment, in percent at plan rates, when
    /// preferring a node. Zero requires full coverage. Omit for no limit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(with = "Option<i32>", range(min = 0, max = 100))]
    pub max_overage_percent: Option<u8>,
    /// Original purchase term used for pricing, not remaining validity.
    pub term: SavingsPlanTerm,
    pub payment_option: PaymentOption,
}

/// A Savings Plan restricted to one region and instance family.
#[derive(Clone, Debug, Deserialize, KubeSchema, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct EC2InstanceSavingsPlan {
    #[schemars(length(min = 1, max = 63))]
    pub region: String,
    #[schemars(length(min = 1, max = 63), regex(pattern = "^[a-z][a-z0-9-]*$"))]
    pub instance_family: String,
    #[schemars(schema_with = "positive_decimal")]
    pub hourly_commitment: String,
    /// Maximum excess over hourlyCommitment, in percent at plan rates, when
    /// preferring a node. Zero requires full coverage. Omit for no limit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(with = "Option<i32>", range(min = 0, max = 100))]
    pub max_overage_percent: Option<u8>,
    pub term: SavingsPlanTerm,
    pub payment_option: PaymentOption,
}

/// Linux/UNIX, default-tenancy RI coverage, expressed as instance type and count.
#[derive(Clone, Debug, Deserialize, KubeSchema, Serialize)]
#[serde(rename_all = "camelCase")]
#[x_kube(validation = (
    "self.scope == 'Zonal' ? (has(self.zone)) : !has(self.zone)",
    "zone is required for Zonal scope and must be omitted for Regional scope"
))]
pub struct ReservedInstance {
    #[schemars(length(min = 1, max = 63))]
    pub region: String,
    pub scope: ReservationScope,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(length(min = 1, max = 63))]
    pub zone: Option<String>,
    #[schemars(length(min = 1, max = 63), regex(pattern = r"^[a-z0-9-]+\.[a-z0-9]+$"))]
    pub instance_type: String,
    #[schemars(with = "i64", range(min = 1, max = 4_294_967_295.0))]
    pub count: u32,
}

#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, Ord, PartialEq, PartialOrd, Serialize)]
pub enum SavingsPlanTerm {
    #[serde(rename = "1y")]
    OneYear,
    #[serde(rename = "3y")]
    ThreeYears,
}

#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, Ord, PartialEq, PartialOrd, Serialize)]
pub enum PaymentOption {
    NoUpfront,
    PartialUpfront,
    AllUpfront,
}

#[derive(Clone, Debug, Deserialize, JsonSchema, Serialize)]
pub enum ReservationScope {
    Regional,
    Zonal,
}

fn positive_decimal(_: &mut SchemaGenerator) -> Schema {
    json_schema!({
        "type": "string",
        "maxLength": 64,
        "pattern": "^([1-9][0-9]*(\\.[0-9]+)?|0\\.[0-9]*[1-9][0-9]*)$"
    })
}
