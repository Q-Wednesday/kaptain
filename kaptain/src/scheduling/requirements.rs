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

use kaptain_api::v1alpha1::node_pool::{Requirement, RequirementOperator};

// Kubernetes node selector operators. Gte and Lte are specific to NodePool requirements.
pub(super) const IN: &str = "In";
pub(super) const NOT_IN: &str = "NotIn";
pub(super) const EXISTS: &str = "Exists";
pub(super) const DOES_NOT_EXIST: &str = "DoesNotExist";
const GT: &str = "Gt";
const LT: &str = "Lt";

pub(crate) fn satisfies(req: &Requirement, value: Option<&str>) -> bool {
    compare(&req.operator, &req.values, value)
}

pub(super) fn matches(operator: &str, values: &[impl AsRef<str>], value: Option<&str>) -> bool {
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

fn compare(
    operator: &RequirementOperator,
    values: &[impl AsRef<str>],
    value: Option<&str>,
) -> bool {
    let numeric_order = || {
        let [limit] = values else {
            return None;
        };
        let actual = value?.parse::<i64>().ok()?;
        Some(actual.cmp(&limit.as_ref().parse().ok()?))
    };
    match operator {
        RequirementOperator::In => value.is_some_and(|v| values.iter().any(|s| s.as_ref() == v)),
        RequirementOperator::NotIn => value.is_none_or(|v| values.iter().all(|s| s.as_ref() != v)),
        RequirementOperator::Exists => value.is_some(),
        RequirementOperator::DoesNotExist => value.is_none(),
        RequirementOperator::Gt => numeric_order().is_some_and(Ordering::is_gt),
        RequirementOperator::Gte => numeric_order().is_some_and(Ordering::is_ge),
        RequirementOperator::Lt => numeric_order().is_some_and(Ordering::is_lt),
        RequirementOperator::Lte => numeric_order().is_some_and(Ordering::is_le),
    }
}
