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
use kaptain_api::core::v1alpha1::node_pool::{Requirement, RequirementOperator};

// Kubernetes node selector operators. Gte and Lte are specific to NodePool requirements.
pub(crate) const IN: &str = "In";
pub(crate) const NOT_IN: &str = "NotIn";
pub(crate) const EXISTS: &str = "Exists";
pub(crate) const DOES_NOT_EXIST: &str = "DoesNotExist";
const GT: &str = "Gt";
const LT: &str = "Lt";

pub(crate) fn satisfies(req: &Requirement, value: Option<&str>) -> bool {
    compare(&req.operator, &req.values, value)
}

pub(crate) fn matches_selector(req: &NodeSelectorRequirement, value: Option<&str>) -> bool {
    matches(
        &req.operator,
        req.values.as_deref().unwrap_or_default(),
        value,
    )
}

pub(crate) fn matches(operator: &str, values: &[impl AsRef<str>], value: Option<&str>) -> bool {
    let operator = match operator {
        IN => RequirementOperator::In,
        NOT_IN => RequirementOperator::NotIn,
        EXISTS => RequirementOperator::Exists,
        DOES_NOT_EXIST => RequirementOperator::DoesNotExist,
        GT => RequirementOperator::Gt,
        LT => RequirementOperator::Lt,
        _ => return false,
    };
    compare(&operator, values, value)
}

/// A pod can count on a requirement only if every allowed label satisfies it.
pub(crate) fn guarantees(req: &Requirement, op: &str, values: &[&str]) -> bool {
    use RequirementOperator::{DoesNotExist, Exists, Gt, Gte, In, Lt, Lte};

    if op == NOT_IN {
        return values.iter().all(|v| !satisfies(req, Some(v)));
    }
    let bound = || numeric_order(values, req.values.first().map(String::as_str));
    match (&req.operator, op) {
        (In, _) => {
            !req.values.is_empty() && req.values.iter().all(|v| matches(op, values, Some(v)))
        }
        (DoesNotExist, _) => matches(op, values, None),
        (Exists | Gt | Gte | Lt | Lte, EXISTS) => true,
        (Gt, GT) => bound().is_some_and(Ordering::is_ge),
        (Gte, GT) => bound().is_some_and(Ordering::is_gt),
        (Lt, LT) => bound().is_some_and(Ordering::is_le),
        (Lte, LT) => bound().is_some_and(Ordering::is_lt),
        _ => false,
    }
}

fn numeric_order(values: &[impl AsRef<str>], value: Option<&str>) -> Option<Ordering> {
    let [limit] = values else { return None };
    let actual = value?.parse::<i64>().ok()?;
    Some(actual.cmp(&limit.as_ref().parse().ok()?))
}

fn compare(
    operator: &RequirementOperator,
    values: &[impl AsRef<str>],
    value: Option<&str>,
) -> bool {
    let order = || numeric_order(values, value);
    match operator {
        RequirementOperator::In => value.is_some_and(|v| values.iter().any(|s| s.as_ref() == v)),
        RequirementOperator::NotIn => value.is_none_or(|v| values.iter().all(|s| s.as_ref() != v)),
        RequirementOperator::Exists => value.is_some(),
        RequirementOperator::DoesNotExist => value.is_none(),
        RequirementOperator::Gt => order().is_some_and(Ordering::is_gt),
        RequirementOperator::Gte => order().is_some_and(Ordering::is_ge),
        RequirementOperator::Lt => order().is_some_and(Ordering::is_lt),
        RequirementOperator::Lte => order().is_some_and(Ordering::is_le),
    }
}
