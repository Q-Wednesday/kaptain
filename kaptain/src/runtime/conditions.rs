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

//! Read current-generation conditions consistently during scheduling and launch.

use k8s_openapi::apimachinery::pkg::apis::meta::v1::Condition;

pub(crate) const STATUS_TRUE: &str = "True";
pub(crate) const STATUS_FALSE: &str = "False";
pub(crate) const STATUS_UNKNOWN: &str = "Unknown";

pub(crate) const READY: &str = "Ready";

/// A condition from an earlier specification cannot establish current readiness.
pub(crate) fn current_condition<'a>(
    conditions: &'a [Condition],
    kind: &str,
    generation: Option<i64>,
) -> Option<&'a Condition> {
    let generation = generation?;
    conditions
        .iter()
        .find(|c| c.type_ == kind && c.observed_generation == Some(generation))
}

pub(crate) fn condition_status<'a>(
    conditions: &'a [Condition],
    kind: &str,
    generation: Option<i64>,
) -> &'a str {
    current_condition(conditions, kind, generation).map_or(STATUS_UNKNOWN, |c| c.status.as_str())
}
