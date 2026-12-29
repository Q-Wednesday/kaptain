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

//! Verify the local NRI session and kubelet capacity before the first untaint.

use k8s_openapi::api::apps::v1::DaemonSet;
use k8s_openapi::api::core::v1::{Node, Pod};
use k8s_openapi::jiff::Timestamp;
use kaptain_api::core::v1alpha1::NodeInstance;
use kaptain_api::cpu::{
    CPU_NORMALIZATION_RATIO, CPU_NORMALIZATION_READY, CPU_NORMALIZATION_READY_TTL_SECONDS,
    CpuNormalizationReadiness, CpuRatio, ORIGINAL_CPU,
};
use kube::runtime::reflector::ObjectRef;
use kube::{Api, Client, ResourceExt};

use crate::controllers::conditions::{REGISTERED, has_condition, ready_status};
use crate::labels::LABEL_REGISTERED;
use crate::model::node::{NO_EXECUTE, TAINT_UNREGISTERED, unregistered, unschedulable};
use crate::model::resources::{RESOURCE_CPU, original_cpu, scale_cpu, units};
use crate::runtime::{Manager, SharedStore};

const AGENT: &str = "kaptain-node-agent";

pub(super) struct Readiness {
    namespace: String,
    pods: SharedStore<Pod>,
    sets: SharedStore<DaemonSet>,
}

impl Readiness {
    pub(super) fn new(manager: &mut Manager, client: &Client) -> Self {
        Self {
            namespace: client.default_namespace().into(),
            pods: manager.store(&Api::all(client.clone())),
            sets: manager.store(&Api::all(client.clone())),
        }
    }

    pub(super) fn release(&self, ni: &NodeInstance, node: &Node) -> Option<Node> {
        let baseline = ni.spec.cpu_normalization_baseline.as_ref()?;
        if !has_condition(ni, REGISTERED)
            || !unregistered(node)
            || unschedulable(node)
            || node.metadata.deletion_timestamp.is_some()
            || !capacity_ready(ni, node)
        {
            return None;
        }
        let report: CpuNormalizationReadiness =
            serde_json::from_str(node.annotations().get(CPU_NORMALIZATION_READY)?).ok()?;
        if &report.baseline != baseline
            || report.node_uid.is_empty()
            || node.metadata.uid.as_ref() != Some(&report.node_uid)
            || node.annotations().get(CPU_NORMALIZATION_RATIO) != Some(&report.ratio)
        {
            return None;
        }
        let pod_key = ObjectRef::new(&report.pod_name).within(&self.namespace);
        let set_key = ObjectRef::new(AGENT).within(&self.namespace);
        // Both reflectors are shared with provisioning. A later report retries a cold cache.
        let pod = self.pods.get_if_ready(&pod_key)?;
        let set = self.sets.get_if_ready(&set_key)?;
        let age = Timestamp::now()
            .as_second()
            .checked_sub(report.reported_at)?;
        if !(0..CPU_NORMALIZATION_READY_TTL_SECONDS as i64).contains(&age)
            || !current_agent(&pod, &set, node.metadata.name.as_deref()?, &report)
        {
            return None;
        }
        let mut updated = node.clone();
        updated.annotations_mut().remove(CPU_NORMALIZATION_READY);
        updated.spec.as_mut()?.taints.as_mut()?.retain(|t| {
            t.key != TAINT_UNREGISTERED
                || t.effect != NO_EXECUTE
                || t.value.as_ref().is_some_and(|v| !v.is_empty())
        });
        (!unregistered(&updated)).then_some(updated)
    }
}

fn current_agent(
    pod: &Pod,
    set: &DaemonSet,
    node: &str,
    report: &CpuNormalizationReadiness,
) -> bool {
    let (Some(spec), Some(status)) = (&pod.spec, &pod.status) else {
        return false;
    };
    let same_pod = pod.metadata.deletion_timestamp.is_none()
        && !report.pod_uid.is_empty()
        && pod.metadata.uid.as_ref() == Some(&report.pod_uid)
        && spec.node_name.as_deref() == Some(node);
    let owned = set.metadata.deletion_timestamp.is_none()
        && pod.owner_references().iter().any(|owner| {
            owner.controller == Some(true)
                && !owner.uid.is_empty()
                && set.metadata.uid.as_ref() == Some(&owner.uid)
        });
    let ready = status.container_statuses.iter().flatten().any(|c| {
        let running = c.state.as_ref().and_then(|s| s.running.as_ref());
        let Some(start) = running.and_then(|r| r.started_at.as_ref()) else {
            return false;
        };
        // A report in the restart second may belong to the previous container.
        let started = start.0.as_second();
        c.name == AGENT
            && c.ready
            && (started < report.reported_at
                || (c.restart_count == 0 && started == report.reported_at))
    });
    same_pod && owned && ready
}

pub(super) fn capacity_ready(ni: &NodeInstance, node: &Node) -> bool {
    let Some(expected) = ni
        .status
        .as_ref()
        .and_then(|s| s.cpu_normalization_ratio.as_ref())
    else {
        return false;
    };
    if node.labels().get(LABEL_REGISTERED).map(String::as_str) != Some("true")
        || node.annotations().get(CPU_NORMALIZATION_RATIO) != Some(expected)
    {
        return false;
    }
    let Ok(ratio) = expected.parse::<CpuRatio>() else {
        return false;
    };
    let scaled = node
        .annotations()
        .get(ORIGINAL_CPU)
        .and_then(|v| original_cpu(v))
        .and_then(|raw| scale_cpu(raw, &ratio));
    let actual = ready_status(node)
        .and_then(|s| s.allocatable.as_ref()?.get(RESOURCE_CPU))
        .and_then(|cpu| units(RESOURCE_CPU, cpu).ok());
    let Ok(requested) = ni
        .spec
        .requests
        .get(RESOURCE_CPU)
        .map(|cpu| units(RESOURCE_CPU, cpu))
        .transpose()
    else {
        return false;
    };
    actual == scaled && actual.is_some_and(|cpu| cpu > 0 && cpu >= requested.unwrap_or_default())
}

#[cfg(test)]
mod tests;
