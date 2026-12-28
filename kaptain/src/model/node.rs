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

//! Node identity and taints shared by scheduling, bootstrap and registration.

use k8s_openapi::api::core::v1::{Node, Taint};
pub(crate) use kaptain_api::cpu::CPU_NORMALIZATION_RATIO;
use kaptain_api::interruption::INTERRUPTION_ANNOTATION;
pub(crate) use kaptain_api::v1alpha1::common::{NO_EXECUTE, NO_SCHEDULE};
use kube::ResourceExt;

pub(crate) const TAINT_NOT_READY: &str = "node.kubernetes.io/not-ready";
pub(crate) const TAINT_UNREACHABLE: &str = "node.kubernetes.io/unreachable";
pub(crate) const TAINT_UNINITIALIZED: &str = "node.cloudprovider.kubernetes.io/uninitialized";
pub(crate) const TAINT_UNSCHEDULABLE: &str = "node.kubernetes.io/unschedulable";
pub(crate) const TAINT_UNREGISTERED: &str = "kaptain.sh/unregistered";
const TAINT_DISRUPTING: &str = "kaptain.sh/disrupting";

fn disruption_taint(t: &Taint) -> bool {
    t.key == TAINT_DISRUPTING && t.effect == NO_SCHEDULE
}

pub(crate) fn disruption_taints(node: &Node, enable: bool) -> Vec<Taint> {
    let mut taints = node
        .spec
        .as_ref()
        .and_then(|s| s.taints.clone())
        .unwrap_or_default();
    if !enable {
        taints
            .retain(|t| !disruption_taint(t) || t.value.as_deref().is_some_and(|v| !v.is_empty()));
    } else if !taints.iter().any(disruption_taint) {
        taints.push(Taint {
            key: TAINT_DISRUPTING.into(),
            effect: NO_SCHEDULE.into(),
            ..Default::default()
        });
    }
    taints
}

fn has_taint(node: &Node, predicate: impl Fn(&Taint) -> bool) -> bool {
    node.spec
        .as_ref()
        .and_then(|s| s.taints.as_ref())
        .is_some_and(|taints| taints.iter().any(predicate))
}

pub(crate) fn disrupting(node: &Node) -> bool {
    has_taint(node, disruption_taint)
}

pub(crate) fn unregistered(node: &Node) -> bool {
    has_taint(node, |t| {
        t.key == TAINT_UNREGISTERED && t.effect == NO_EXECUTE
    })
}

pub(crate) fn unschedulable(node: &Node) -> bool {
    node.spec
        .as_ref()
        .is_some_and(|spec| spec.unschedulable == Some(true))
}

pub(crate) fn interrupted(node: &Node) -> bool {
    node.annotations().contains_key(INTERRUPTION_ANNOTATION)
}

pub(crate) fn provider_id(node: &Node) -> Option<&str> {
    node.spec
        .as_ref()?
        .provider_id
        .as_deref()
        .filter(|id| !id.is_empty())
}
