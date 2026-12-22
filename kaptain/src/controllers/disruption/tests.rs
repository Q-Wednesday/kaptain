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

use std::collections::HashSet;

use k8s_openapi::api::core::v1::Pod;
use kube::runtime::reflector;
use kube::runtime::watcher::Event;

use super::*;
use crate::controllers::nomination::FINALIZER;
use crate::labels::LABEL_NODE_POOL;

fn pool() -> NodePool {
    serde_json::from_value(json!({
        "metadata": {"name": "workers", "uid": "pool", "resourceVersion": "9"},
        "spec": {"templateRef": {"kind": "AWSNodeTemplate", "name": "default"}}
    }))
    .unwrap()
}

#[test]
fn only_active_delete_pools_can_reclaim_empty_nodes() {
    let enabled = |pool: &NodePool| !active_pools::<Empty>(&[Arc::new(pool.clone())]).is_empty();
    let mut pool = pool();
    assert!(enabled(&pool));
    pool.spec.reuse_ttl = "6h".into();
    assert!(!enabled(&pool));
    pool.spec.reuse_ttl = "0s".into();
    pool.spec.coordinated_disruption = true;
    assert!(!enabled(&pool));
    pool.spec.coordinated_disruption = false;
    pool.spec.disruption_rules.clear();
    assert!(!enabled(&pool));
}

#[test]
fn pod_activity_tracks_short_jobs_without_counting_heartbeats() {
    let activity = Activity::default();
    let (store, mut writer) = reflector::store();
    let mut pod: Pod = serde_json::from_value(json!({
        "metadata":{"name":"worker","namespace":"default"},
        "spec":{"nodeName":"node","containers":[]}
    }))
    .unwrap();
    let mut apply = |event: Event<Pod>| {
        activity.observe(&store, &Ok(event.clone()));
        writer.apply_watcher_event(&event);
    };
    apply(Event::Apply(pod.clone()));
    let time = activity.last("node").unwrap();
    pod.status.get_or_insert_default().phase = Some("Running".into());
    apply(Event::Apply(pod.clone()));
    assert_eq!(activity.last("node"), Some(time));
    let before_delete = Timestamp::now();
    apply(Event::Delete(pod));
    let last = activity.last("node").unwrap();
    assert!(last >= before_delete);

    let (mut ni, _) = worker();
    let mut registering = ni.clone();
    registering.status.as_mut().unwrap().conditions.clear();
    assert_eq!(activity.pending_update(&registering), None);
    assert_eq!(activity.pending_update(&ni), Some(last));
    ni.status.as_mut().unwrap().last_pod_event_time = Some(Time(last));
    assert_eq!(activity.pending_update(&ni), None);
}

fn worker() -> (NodeInstance, Node) {
    let ni: NodeInstance = serde_json::from_value(json!({
        "metadata":{"name":"worker", "uid":"worker-uid","resourceVersion":"7","generation":1, "finalizers":[FINALIZER],
            "ownerReferences":[{"apiVersion":"kaptain.sh/v1alpha1","kind":"NodePool",
                "controller":true,"name":"workers","uid":"pool"}],
            "labels":{LABEL_NODE_POOL:"workers"}},
        "spec":{"templateRef":{"kind":"AWSNodeTemplate","name":"default"},"requirements":[]},
        "status":{"nodeName":"node","providerID":"example:///one","powerState":"Running",
            "conditions": (["Initialized","Ready"].map(|kind| json!({
                "type":kind,"status":"True","reason":kind,"observedGeneration":1,
                "lastTransitionTime":"2026-01-01T00:00:00Z","message":""
            })))}
    }))
    .unwrap();
    let node: Node = serde_json::from_value(json!({
        "metadata":{"name":"node","uid":"node-uid","resourceVersion":"8","finalizers":[FINALIZER],"labels":{LABEL_NODE_POOL:"workers"}},
        "spec":{"providerID":"example:///one","taints":[{"key":"dedicated","effect":"NoSchedule"}]},
        "status":{"conditions":[{"type":"Ready","status":"True"}]}
    }))
    .unwrap();
    (ni, node)
}

#[test]
fn scheduler_and_provisioner_nominations_block_validation() {
    let (ni, node) = worker();
    let instances = [Arc::new(ni)];
    let nodes = [Arc::new(node)];
    let pools = [Arc::new(pool())];
    let active = active_pools::<Empty>(&pools);
    let activity = Activity::default();
    let mut waiting = HashMap::new();
    let mut pod = Pod {
        spec: Some(Default::default()),
        ..Default::default()
    };
    pod.status.get_or_insert_default().nominated_node_name = Some("node".into());
    let pods = [Arc::new(pod)];
    let busy = Snapshot::new(&instances, &nodes, &pods);
    busy.select(&active, &activity, &mut waiting, Timestamp::now());
    assert!(waiting.is_empty());

    let empty = Snapshot::new(&instances, &nodes, &[]);
    empty.select(&active, &activity, &mut waiting, Timestamp::now());
    assert_eq!(waiting.len(), 1);
    activity.nominate(HashSet::from(["node".into()]));
    empty.select(&active, &activity, &mut waiting, Timestamp::now());
    assert!(waiting.is_empty());
}

#[test]
fn short_job_restarts_validation_even_with_zero_idle_delay() {
    let (mut ni, node) = worker();
    let nodes = [Arc::new(node)];
    let mut pool = pool();
    pool.spec.consolidate_after = "0s".into();
    let pools = [Arc::new(pool)];
    let active = active_pools::<Empty>(&pools);
    let activity = Activity::default();
    let mut waiting = HashMap::new();
    let mut validated = |ni: &NodeInstance, now: Timestamp| {
        let instances = [Arc::new(ni.clone())];
        Snapshot::new(&instances, &nodes, &[])
            .select(&active, &activity, &mut waiting, now)
            .candidates
            .len()
    };
    let start: Timestamp = "2026-01-01T00:10:00Z".parse().unwrap();
    assert_eq!(validated(&ni, start), 0);
    ni.status.as_mut().unwrap().last_pod_event_time = Some(Time(start + Duration::from_secs(10)));
    let next = start + VALIDATION_DELAY;
    assert_eq!(validated(&ni, next), 0);
    assert_eq!(validated(&ni, next + VALIDATION_DELAY), 1);
}
