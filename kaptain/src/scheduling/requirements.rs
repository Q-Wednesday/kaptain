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

//! Compare node labels with pool requirements and Kubernetes node selectors.

use std::cmp::Ordering;

use k8s_openapi::api::core::v1::NodeSelectorRequirement;
use kaptain_api::v1alpha1::node_pool::{Requirement, RequirementOperator};

pub(crate) fn satisfies(req: &Requirement, value: Option<&str>) -> bool {
    compare(&req.operator, &req.values, value)
}

pub(super) fn matches(req: &NodeSelectorRequirement, value: Option<&str>) -> bool {
    let operator = match req.operator.as_str() {
        "In" => RequirementOperator::In,
        "NotIn" => RequirementOperator::NotIn,
        "Exists" => RequirementOperator::Exists,
        "DoesNotExist" => RequirementOperator::DoesNotExist,
        "Gt" => RequirementOperator::Gt,
        "Lt" => RequirementOperator::Lt,
        _ => return false,
    };
    compare(&operator, req.values.as_deref().unwrap_or_default(), value)
}

fn compare(operator: &RequirementOperator, values: &[String], value: Option<&str>) -> bool {
    let numeric_order = || {
        let [limit] = values else {
            return None;
        };
        let actual = value?.parse::<i64>().ok()?;
        Some(actual.cmp(&limit.parse().ok()?))
    };
    match operator {
        RequirementOperator::In => value.is_some_and(|v| values.iter().any(|s| s == v)),
        RequirementOperator::NotIn => value.is_none_or(|v| values.iter().all(|s| s != v)),
        RequirementOperator::Exists => value.is_some(),
        RequirementOperator::DoesNotExist => value.is_none(),
        RequirementOperator::Gt => numeric_order().is_some_and(Ordering::is_gt),
        RequirementOperator::Gte => numeric_order().is_some_and(Ordering::is_ge),
        RequirementOperator::Lt => numeric_order().is_some_and(Ordering::is_lt),
        RequirementOperator::Lte => numeric_order().is_some_and(Ordering::is_le),
    }
}
