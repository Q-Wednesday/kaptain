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
const TAINT_RETIRING: &str = "kaptain.sh/retiring";

fn no_schedule_taint(key: &str) -> impl Fn(&Taint) -> bool + '_ {
    move |t| t.key == key && t.effect == NO_SCHEDULE
}

fn taints(node: &Node) -> &[Taint] {
    node.spec
        .as_ref()
        .and_then(|s| s.taints.as_deref())
        .unwrap_or_default()
}

fn updated_taints(current: &[Taint], key: &str, enable: bool) -> Option<Vec<Taint>> {
    let matches = no_schedule_taint(key);
    if enable {
        if current.iter().any(matches) {
            return None;
        }
        let mut updated = current.to_vec();
        updated.push(Taint {
            key: key.into(),
            effect: NO_SCHEDULE.into(),
            ..Default::default()
        });
        return Some(updated);
    }
    // Only empty-valued taints belong to the controller.
    let index = current
        .iter()
        .position(|t| matches(t) && t.value.as_deref().is_none_or(str::is_empty))?;
    let mut updated = current.to_vec();
    updated.remove(index);
    Some(updated)
}

pub(crate) fn disruption_taints(node: &Node, enable: bool) -> Vec<Taint> {
    let current = taints(node);
    updated_taints(current, TAINT_DISRUPTING, enable).unwrap_or_else(|| current.to_vec())
}

pub(crate) fn retiring_taints(node: &Node, enable: bool) -> Option<Vec<Taint>> {
    updated_taints(taints(node), TAINT_RETIRING, enable)
}

pub(crate) fn disrupting(node: &Node) -> bool {
    taints(node).iter().any(no_schedule_taint(TAINT_DISRUPTING))
}

pub(crate) fn retiring(node: &Node) -> bool {
    taints(node).iter().any(no_schedule_taint(TAINT_RETIRING))
}

pub(crate) fn unregistered(node: &Node) -> bool {
    taints(node)
        .iter()
        .any(|t| t.key == TAINT_UNREGISTERED && t.effect == NO_EXECUTE)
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
