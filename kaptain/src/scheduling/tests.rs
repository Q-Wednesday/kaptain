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

use std::sync::Arc;

use super::batch::PoolMatch;
use super::constraints::PodConstraints;
use super::*;
use crate::labels::{ARCH_AMD64, ARCH_ARM64, LABEL_ARCH, LABEL_INSTANCE_CPU};
use crate::providers::instance_type::{Capacity, CapacityType};

fn machine(arch: &str, zone: &str, capacity_type: CapacityType) -> InstanceType {
    InstanceType {
        name: format!("test-{arch}"),
        labels: [
            (LABEL_ARCH.into(), arch.into()),
            (LABEL_INSTANCE_CPU.into(), "2".into()),
        ]
        .into(),
        capacity: Capacity::new(2, 7680),
        allocatable: Default::default(),
        offerings: vec![Offering {
            zone: zone.into(),
            capacity_type,
            price: None,
        }],
    }
}

fn machines() -> [InstanceType; 3] {
    [
        machine(ARCH_AMD64, "us-east-1a", CapacityType::Spot),
        machine(ARCH_AMD64, "us-east-1b", CapacityType::OnDemand),
        machine(ARCH_ARM64, "us-east-1a", CapacityType::Spot),
    ]
}

fn view<'a>(pool: &'a NodePool, types: &'a [InstanceType]) -> PoolView<'a> {
    // Every test machine has one offering.
    PoolView {
        pool,
        types,
        indices: &[(0, 0), (1, 0), (2, 0), (3, 0)][..types.len()],
    }
}

fn scan(spec: &str, node: &str) -> Vec<(usize, Eligibility)> {
    let spec: PodSpec = serde_saphyr::from_str(spec).unwrap();
    let mut pool: NodePool = serde_saphyr::from_str(sample!("nodepool.yaml")).unwrap();
    pool.spec.node = Some(serde_saphyr::from_str(node).unwrap());
    let machines = machines();
    PodConstraints::new(&spec)
        .scan(view(&pool, &machines))
        .into_iter()
        .flatten()
        .map(|(id, state)| (id, state.for_pod(&spec)))
        .filter(|(_, state)| *state != Eligibility::Rejected)
        .collect()
}

#[test]
fn selector_and_required_terms_keep_offering_combinations_intact() {
    let spec = r#"
containers: []
nodeSelector:
  example.com/team: build
  kaptain.sh/nodepool: general-on-demand
affinity:
  nodeAffinity:
    requiredDuringSchedulingIgnoredDuringExecution:
      nodeSelectorTerms:
      - {}
      - matchExpressions:
        - {key: kubernetes.io/arch, operator: In, values: [amd64]}
        - {key: topology.kubernetes.io/zone, operator: In, values: [us-east-1b]}
      - matchExpressions:
        - {key: kubernetes.io/arch, operator: In, values: [arm64]}
        - {key: kaptain.sh/instance-cpu, operator: Gt, values: ["1"]}
        - {key: missing, operator: NotIn, values: [excluded]}
"#;
    let labels = "labels: {example.com/team: build}";
    assert_eq!(
        scan(spec, labels),
        [(1, Eligibility::Matched), (2, Eligibility::Matched)]
    );
    assert!(scan(spec, "{}").is_empty());
    let unavailable = r#"
containers: []
nodeSelector: {topology.kubernetes.io/zone: us-east-1b, kaptain.sh/capacity-type: spot}
"#;
    assert!(scan(unavailable, "{}").is_empty());
}

#[test]
fn unknown_node_identity_preserves_only_viable_branches() {
    let spec = r#"
containers: []
affinity:
  nodeAffinity:
    requiredDuringSchedulingIgnoredDuringExecution:
      nodeSelectorTerms:
      - matchFields:
        - {key: metadata.name, operator: In, values: [worker]}
        matchExpressions:
        - {key: kubernetes.io/arch, operator: In, values: [amd64]}
      - matchExpressions:
        - {key: topology.kubernetes.io/zone, operator: In, values: [us-east-1b]}
"#;
    assert_eq!(
        scan(spec, "{}"),
        [(0, Eligibility::Deferred), (1, Eligibility::Matched)]
    );
    let pvc = r#"
containers: []
nodeSelector: {kubernetes.io/arch: arm64}
volumes:
- name: data
  persistentVolumeClaim: {claimName: data}
"#;
    assert_eq!(scan(pvc, "{}"), [(2, Eligibility::Deferred)]);
}

#[test]
fn every_permanent_hard_taint_requires_a_toleration() {
    let node = r#"
taints:
- {key: dedicated, value: ci, effect: NoSchedule}
- {key: reserved, effect: NoExecute}
- {key: avoid, effect: PreferNoSchedule}
startupTaints:
- {key: bootstrap, effect: NoSchedule}
"#;
    let spec = r#"
containers: []
tolerations:
- {key: dedicated, value: ci}
- {operator: Exists, effect: NoExecute}
"#;
    assert_eq!(scan(spec, node).len(), 3);
    assert!(scan(&spec.replace("ci", "other"), node).is_empty());
    assert!(scan(&spec.replace("NoExecute", "NoSchedule"), node).is_empty());
}

#[tokio::test]
async fn equivalent_constraints_share_full_results_but_defer_each_pod_separately() {
    let spec = r#"
containers: [{name: app, resources: {requests: {cpu: "1"}}}]
tolerations: [{key: ci, value: build}]
affinity:
  nodeAffinity:
    requiredDuringSchedulingIgnoredDuringExecution:
      nodeSelectorTerms:
      - matchExpressions:
        - {key: kubernetes.io/arch, operator: In, values: [amd64, other]}
        - {key: kubernetes.io/hostname, operator: In, values: [worker]}
      - matchExpressions:
        - {key: topology.kubernetes.io/zone, operator: In, values: [us-east-1b]}
"#;
    let with_pvc: PodSpec = serde_saphyr::from_str(&format!(
        "{spec}volumes: [{{name: data, persistentVolumeClaim: {{claimName: data}}}}]"
    ))
    .unwrap();
    let replica: PodSpec = serde_saphyr::from_str(
        &spec
            .replace("amd64, other", "other, amd64, amd64")
            .replace("key: ci", "key: ci, operator: Equal")
            .replace("cpu: \"1\"", "cpu: \"4\""),
    )
    .unwrap();
    let pool: NodePool = serde_saphyr::from_str(sample!("nodepool.yaml")).unwrap();
    let machines = machines();
    let pools = [view(&pool, &machines)];
    let mut batch = BatchMatches::new(&pools, usize::MAX);
    let first = batch.match_pod(&with_pvc).await;
    let second = batch.match_pod(&replica).await;
    assert_eq!(first.eligibility, Eligibility::Deferred);
    assert_eq!(second.eligibility, Eligibility::Matched);
    assert!(Arc::ptr_eq(&first.pools, &second.pools));
    assert_eq!(
        &*second.pools,
        &[(
            0,
            PoolMatch::Selected {
                matched: vec![1],
                deferred: vec![0]
            }
        )]
    );
    assert_eq!((batch.stats().hits, batch.stats().checks), (1, 3));
}

#[tokio::test]
async fn empty_matches_are_cached_and_unrestricted_pods_still_check_taints() {
    let pool: NodePool = serde_saphyr::from_str(sample!("nodepool.yaml")).unwrap();
    let mut dedicated = pool.clone();
    dedicated.spec.node =
        Some(serde_saphyr::from_str("taints: [{key: dedicated, effect: NoSchedule}]").unwrap());
    let machines = machines();
    let pools = [view(&dedicated, &machines), view(&pool, &machines)];
    let missing: PodSpec = serde_saphyr::from_str(
        "containers: []\nnodeSelector: {topology.kubernetes.io/zone: unknown}",
    )
    .unwrap();
    let any = PodSpec::default();
    let mut batch = BatchMatches::new(&pools, usize::MAX);
    for _ in 0..2 {
        assert_eq!(
            batch.match_pod(&missing).await.eligibility,
            Eligibility::Rejected
        );
    }
    assert_eq!(&*batch.match_pod(&any).await.pools, &[(1, PoolMatch::All)]);
    let stats = batch.stats();
    assert_eq!((batch.cached_groups(), stats.hits, stats.checks), (2, 1, 3));

    let mut uncached = BatchMatches::new(&pools, 0);
    assert_eq!(
        &*uncached.match_pod(&any).await.pools,
        &[(1, PoolMatch::All)]
    );
    assert_eq!(
        (uncached.cached_groups(), uncached.stats().fallbacks),
        (0, 1)
    );
}

#[tokio::test]
async fn cache_keeps_arch_and_zone_pairs_in_separate_affinity_terms() {
    let pod = |amd64_zone: &str, arm64_zone: &str| -> PodSpec {
        serde_saphyr::from_str(&format!(
            r#"
containers: []
affinity:
  nodeAffinity:
    requiredDuringSchedulingIgnoredDuringExecution:
      nodeSelectorTerms:
      - matchExpressions:
        - {{key: kubernetes.io/arch, operator: In, values: [amd64]}}
        - {{key: topology.kubernetes.io/zone, operator: In, values: [{amd64_zone}]}}
      - matchExpressions:
        - {{key: kubernetes.io/arch, operator: In, values: [arm64]}}
        - {{key: topology.kubernetes.io/zone, operator: In, values: [{arm64_zone}]}}
"#
        ))
        .unwrap()
    };
    let pods = [
        pod("us-east-1a", "us-east-1b"),
        pod("us-east-1b", "us-east-1a"),
    ];
    let pool: NodePool = serde_saphyr::from_str(sample!("nodepool.yaml")).unwrap();
    let mut machines = Vec::from(machines());
    machines.push(machine(ARCH_ARM64, "us-east-1b", CapacityType::OnDemand));
    let pools = [view(&pool, &machines)];
    let mut batch = BatchMatches::new(&pools, usize::MAX);

    for (spec, matched) in pods.iter().zip([vec![0, 3], vec![1, 2]]) {
        let expected = PoolMatch::Selected {
            matched,
            deferred: vec![],
        };
        assert_eq!(&*batch.match_pod(spec).await.pools, &[(0, expected)]);
    }
    assert_eq!((batch.cached_groups(), batch.stats().hits), (2, 0));
}
