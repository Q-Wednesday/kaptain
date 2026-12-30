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

use super::*;
use crate::model::resources::{RESOURCE_CPU, RESOURCE_PODS};

fn remaining<'a>(result: &Placement<'a>) -> Vec<&'a Pod> {
    result.unplaced.iter().map(|(pod, _)| *pod).collect()
}

fn free(cpu: i64, pods: i64) -> Allocatable {
    [(RESOURCE_CPU.into(), cpu), (RESOURCE_PODS.into(), pods)].into()
}

fn worker(name: &str) -> Arc<Node> {
    let mut node = Node::default();
    node.metadata.name = Some(name.into());
    Arc::new(node)
}

fn instance() -> NodeInstance {
    serde_saphyr::from_str(
        r#"
metadata: {name: launching, labels: {kaptain.sh/nodepool: batch}}
spec:
  templateRef: {group: aws.kaptain.sh, kind: AWSNodeTemplate, name: default}
  requirements:
    - {key: topology.kubernetes.io/zone, operator: In, values: [east, west]}
"#,
    )
    .unwrap()
}

fn pod(name: &str, cpu: i64, extra: &str) -> Pod {
    let spec =
        format!("containers: [{{name: app, resources: {{requests: {{cpu: {cpu}m}}}}}}]\n{extra}");
    let mut pod = Pod::default();
    pod.metadata.name = Some(name.into());
    pod.spec = Some(serde_saphyr::from_str(&spec).unwrap());
    pod
}

#[tokio::test]
async fn normalized_targets_accept_request_only_pods_up_to_available_cpu() {
    let mut node = worker("worker");
    Arc::make_mut(&mut node).annotations_mut().insert(
        crate::model::node::CPU_NORMALIZATION_RATIO.into(),
        "1.2".into(),
    );
    let mut ni = instance();
    ni.spec.cpu_normalization_baseline = Some("m5.large".into());
    let job = pod(
        "app",
        500,
        "initContainers: [{name: setup, resources: {requests: {cpu: 600m}}}]",
    );
    let extra = pod("extra", 1, "");
    let result = PlacementBatch {
        hosts: &PodHosts::new(&[node], &[Arc::new(ni)]),
        reserved: 0,
        ready: &mut HashMap::from([("worker".into(), free(600, 2))]),
        in_flight: &mut HashMap::from([("launching".into(), free(600, 2))]),
        anti_affinity: &AntiAffinity::default(),
    }
    .place(
        [&job, &job, &extra].into_iter().map(|pod| (pod, None)),
        usize::MAX,
    )
    .await;
    assert_eq!((result.ready, result.in_flight), (1, 1));
    assert_eq!(remaining(&result), [&extra]);
}

#[tokio::test]
async fn replicas_consume_only_remaining_capacity_in_a_stable_order() {
    let nodes = [worker("z"), worker("y")];
    let instances = [Arc::new(instance())];
    let replicas: Vec<_> = (0..6).map(|i| pod(&i.to_string(), 500, "")).collect();
    let small = pod("small", 100, "");
    let mut pending: Vec<_> = replicas.iter().collect();
    pending.push(&small);

    // With no cursor cache, placement must produce exactly the same result.
    for budget in [0, usize::MAX] {
        let mut ready = HashMap::from([("y".into(), free(600, 2)), ("z".into(), free(1500, 1))]);
        let mut launching = HashMap::from([("launching".into(), free(1000, 3))]);
        let result = PlacementBatch {
            hosts: &PodHosts::new(&nodes, &instances),
            reserved: 0,
            ready: &mut ready,
            in_flight: &mut launching,
            anti_affinity: &AntiAffinity::default(),
        }
        .place(pending.iter().map(|&pod| (pod, None)), budget)
        .await;
        assert_eq!((result.ready, result.in_flight), (3, 2));
        assert_eq!(result.ready_nodes, HashSet::from(["y".into(), "z".into()]));
        assert_eq!(remaining(&result), [&replicas[4], &replicas[5]]);
        assert_eq!(ready["y"], free(0, 0));
        assert_eq!(ready["z"], free(1000, 0));
        assert_eq!(launching["launching"], free(0, 1));
    }
}

#[tokio::test]
async fn placement_prefers_ready_nodes_and_never_assumes_a_possible_zone() {
    let nodes = [worker("worker")];
    let mut ready = HashMap::from([("worker".into(), free(500, 1))]);
    let mut launching = HashMap::from([("launching".into(), free(1500, 3))]);
    let mut ni = instance();
    ni.spec.taints = serde_saphyr::from_str("[{key: batch, effect: NoSchedule}]").unwrap();
    let instances = [Arc::new(ni)];
    let toleration = "tolerations: [{key: batch, operator: Exists}]";
    let any = pod("any", 500, toleration);
    let blocked = pod("blocked", 500, "");
    let zonal = pod(
        "zonal",
        500,
        &format!("{toleration}\nnodeSelector: {{topology.kubernetes.io/zone: east}}"),
    );
    let batch = pod(
        "batch",
        500,
        &format!("{toleration}\nnodeSelector: {{kaptain.sh/nodepool: batch}}"),
    );
    let result = PlacementBatch {
        hosts: &PodHosts::new(&nodes, &instances),
        reserved: 0,
        ready: &mut ready,
        in_flight: &mut launching,
        anti_affinity: &AntiAffinity::default(),
    }
    .place(
        [&any, &blocked, &zonal, &batch]
            .into_iter()
            .map(|pod| (pod, None)),
        usize::MAX,
    )
    .await;
    assert_eq!(remaining(&result), [&blocked, &zonal]);
    assert_eq!(launching["launching"], free(1000, 2));
}

#[tokio::test]
async fn identity_checks_are_per_pod_and_unresolved_workloads_do_not_consume_capacity() {
    let nodes = [worker("worker")];
    let mut ready = HashMap::from([("worker".into(), free(1500, 3))]);
    let pinned = |name| {
        pod(
            name,
            500,
            &format!(
                r#"
affinity:
  nodeAffinity:
    requiredDuringSchedulingIgnoredDuringExecution:
      nodeSelectorTerms:
        - matchFields: [{{key: metadata.name, operator: In, values: [{name}]}}]
"#
            ),
        )
    };
    let other = pinned("other");
    let local = pinned("worker");
    let pvc = pod(
        "pvc",
        500,
        "volumes: [{name: data, persistentVolumeClaim: {claimName: data}}]",
    );
    let result = PlacementBatch {
        hosts: &PodHosts::new(&nodes, &[]),
        reserved: 0,
        ready: &mut ready,
        in_flight: &mut HashMap::new(),
        anti_affinity: &AntiAffinity::default(),
    }
    .place(
        [&other, &pvc, &local].into_iter().map(|pod| (pod, None)),
        usize::MAX,
    )
    .await;
    assert_eq!(remaining(&result), [&other]);
    assert_eq!((result.ready, result.deferred), (1, 1));
    assert_eq!(ready["worker"], free(1000, 2));
}

#[tokio::test]
async fn in_flight_bounds_and_exclusions_must_cover_the_entire_pod_constraint() {
    let mut ni = instance();
    ni.spec.requirements = serde_saphyr::from_str(
        r#"
- {key: cpu, operator: Gte, values: ['8']}
- {key: cpu, operator: Lt, values: ['16']}
- {key: family, operator: NotIn, values: [t3, t2]}
"#,
    )
    .unwrap();
    let constrained = |min, max, family| {
        pod(
            "job",
            500,
            &format!(
                r#"
affinity:
  nodeAffinity:
    requiredDuringSchedulingIgnoredDuringExecution:
      nodeSelectorTerms:
        - matchExpressions:
            - {{key: cpu, operator: Gt, values: ['{min}']}}
            - {{key: cpu, operator: Lt, values: ['{max}']}}
            - {{key: family, operator: NotIn, values: [{family}]}}
"#
            ),
        )
    };
    let fits = constrained(7, 16, "t3");
    let lower = constrained(8, 16, "t3");
    let upper = constrained(7, 15, "t3");
    let family = constrained(7, 16, "t3, t4");
    let invalid = pod("bad", -1, "");
    let result = PlacementBatch {
        hosts: &PodHosts::new(&[], &[Arc::new(ni)]),
        reserved: 0,
        ready: &mut HashMap::new(),
        in_flight: &mut HashMap::from([("launching".into(), free(2000, 4))]),
        anti_affinity: &AntiAffinity::default(),
    }
    .place(
        [&invalid, &lower, &upper, &family, &fits]
            .into_iter()
            .map(|pod| (pod, None)),
        usize::MAX,
    )
    .await;
    assert_eq!(remaining(&result), [&lower, &upper, &family]);
    assert_eq!(
        (result.in_flight, result.invalid_requests, result.deferred),
        (1, 1, 0)
    );
}
