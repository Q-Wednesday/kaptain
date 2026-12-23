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

//! Report drift independently of readiness and disruption budgets.

use k8s_openapi::apimachinery::pkg::apis::meta::v1::{Condition, Time};
use k8s_openapi::jiff::Timestamp;
use kaptain_api::v1alpha1::{NodeInstance, NodePool};

use crate::controllers::conditions::{
    DRIFTED, NO_DRIFT_DETECTED, NODE_POOL_UNAVAILABLE, STATUS_FALSE, STATUS_TRUE, STATUS_UNKNOWN,
    TEMPLATE_REF_CHANGED, set_condition,
};

pub(super) fn update(ni: &NodeInstance, pool: Option<&NodePool>, conditions: &mut Vec<Condition>) {
    let (state, reason, message) = check(ni, pool);
    set_condition(
        conditions,
        DRIFTED,
        state,
        reason,
        message,
        ni.metadata.generation.unwrap_or_default(),
        &Time(Timestamp::now()),
    );
}

fn check(ni: &NodeInstance, pool: Option<&NodePool>) -> (&'static str, &'static str, String) {
    let Some(pool) = pool else {
        return (
            STATUS_UNKNOWN,
            NODE_POOL_UNAVAILABLE,
            "Cannot resolve the owning NodePool".into(),
        );
    };
    let original = &ni.spec.template_ref;
    let current = &pool.spec.template_ref;
    if original != current {
        return (
            STATUS_TRUE,
            TEMPLATE_REF_CHANGED,
            format!(
                "NodePool templateRef changed from {}/{} to {}/{}",
                original.kind, original.name, current.kind, current.name
            ),
        );
    }
    (STATUS_FALSE, NO_DRIFT_DETECTED, String::new())
}
