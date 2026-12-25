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
use kaptain_api::v1alpha1::NodeInstance;
pub(crate) use kaptain_api::v1alpha1::common::{NO_EXECUTE, NO_SCHEDULE};
use kube::ResourceExt;

use super::resources::{RESOURCE_CPU, units};

pub(crate) const CPU_NORMALIZATION_RATIO: &str = "kaptain.sh/cpu-normalization-ratio";

/// Check the published ratio and workload fit. Kubelet reservations can differ from the estimate.
pub(crate) fn cpu_normalization_ready(ni: &NodeInstance, node: &Node) -> bool {
    if ni.spec.cpu_normalization_baseline.is_none() {
        return true;
    }
    let Some(planned) = &ni.status else {
        return false;
    };
    let Some(ratio) = &planned.cpu_normalization_ratio else {
        return false;
    };
    let Ok(requested) = ni
        .spec
        .requests
        .get(RESOURCE_CPU)
        .map(|q| units(RESOURCE_CPU, q))
        .transpose()
    else {
        return false;
    };
    let observed = node
        .status
        .as_ref()
        .and_then(|s| s.allocatable.as_ref()?.get(RESOURCE_CPU))
        .and_then(|q| units(RESOURCE_CPU, q).ok());
    node.annotations().get(CPU_NORMALIZATION_RATIO) == Some(ratio)
        && observed.is_some_and(|cpu| cpu > 0 && cpu >= requested.unwrap_or_default())
}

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

pub(crate) fn disrupting(node: &Node) -> bool {
    node.spec
        .as_ref()
        .and_then(|s| s.taints.as_ref())
        .is_some_and(|taints| taints.iter().any(disruption_taint))
}

pub(crate) fn provider_id(node: &Node) -> Option<&str> {
    node.spec
        .as_ref()?
        .provider_id
        .as_deref()
        .filter(|id| !id.is_empty())
}
