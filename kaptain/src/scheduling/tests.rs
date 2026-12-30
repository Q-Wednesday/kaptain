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

use k8s_openapi::api::core::v1::Node;

use super::batch::{PodMatches, PoolMatch};
use super::constraints::PodConstraints;
use super::*;
use crate::labels::{ARCH_AMD64, ARCH_ARM64, LABEL_ARCH, LABEL_INSTANCE_CPU, LABEL_INSTANCE_TYPE};
use crate::model::instance_type::{Capacity, CapacityType};
use crate::model::resources::{
    RESOURCE_CPU, RESOURCE_EPHEMERAL_STORAGE, RESOURCE_NVIDIA_GPU, RESOURCE_PODS,
};

impl<'a> BatchMatches<'_, 'a> {
    pub(crate) async fn match_pod(&mut self, spec: &'a PodSpec) -> PodMatches {
        self.match_demand(
            spec,
            &Demand::prepare(spec, None, false, Default::default()).unwrap(),
        )
        .await
    }
}

impl PodMatches {
    fn only_pool(&self, index: usize) -> &PoolMatch {
        assert_eq!(self.pools.len(), 1);
        assert_eq!(self.pools[0].index, index);
        &self.pools[0].selection
    }
}

fn machine(arch: &str, zone: &str, capacity_type: CapacityType) -> InstanceType {
    InstanceType {
        name: format!("test-{arch}"),
        labels: [
            (LABEL_ARCH.into(), arch.into()),
            (LABEL_INSTANCE_CPU.into(), "2".into()),
        ]
        .into(),
        capacity: Capacity::new(2, 7680),
        allocatable: [(RESOURCE_CPU.into(), 1930), (RESOURCE_PODS.into(), 29)].into(),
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

fn view<'a>(
    pool: &'a NodePool,
    types: &'a [InstanceType],
    index: &'a OnceCell<OfferingIndex>,
) -> PoolView<'a> {
    // Every test machine has one offering.
    PoolView {
        pool,
        types,
        index,
        overhead: None,
        budget: PoolBudget::default(),
        indices: &[(0, 0), (1, 0), (2, 0), (3, 0)][..types.len()],
    }
}

fn scan(spec: &str, node: &str) -> Vec<(usize, Eligibility)> {
    let spec: PodSpec = serde_saphyr::from_str(spec).unwrap();
    let mut pool: NodePool = serde_saphyr::from_str(sample!("nodepool.yaml")).unwrap();
    pool.spec.node = Some(serde_saphyr::from_str(node).unwrap());
    let machines = machines();
    let index = OnceCell::new();
    let pool = view(&pool, &machines, &index);
    let constraints = PodConstraints::new(&spec);
    let Some(constraints) = constraints.for_pool(pool) else {
        return Vec::new();
    };
    (0..machines.len())
        .map(|id| {
            (
                id,
                constraints
                    .evaluate(pool, id)
                    .for_pod(needs_cluster_state(&spec)),
            )
        })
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
    // Registration resolves the field and label in the same affinity term.
    let spec: PodSpec = serde_saphyr::from_str(spec).unwrap();
    let constraints = PodConstraints::for_daemon(&spec);
    let mut node: Node = serde_saphyr::from_str(
        "metadata: {name: worker, labels: {kubernetes.io/arch: amd64, kubernetes.io/hostname: worker}}",
    ).unwrap();
    assert!(constraints.matches_node(&spec, &node));
    node.metadata.name = Some("other".into());
    assert!(!constraints.matches_node(&spec, &node));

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
            .replace("cpu: \"1\"", "cpu: \"1500m\""),
    )
    .unwrap();
    let larger: PodSpec =
        serde_saphyr::from_str(&spec.replace("cpu: \"1\"", "cpu: \"2\"")).unwrap();
    let pool: NodePool = serde_saphyr::from_str(sample!("nodepool.yaml")).unwrap();
    let mut machines = machines();
    machines[0].allocatable.insert(RESOURCE_CPU.into(), 2000);
    let index = OnceCell::new();
    let pools = [view(&pool, &machines, &index)];
    let mut batch = BatchMatches::new(&pools, usize::MAX);
    let first = batch.match_pod(&with_pvc).await;
    let second = batch.match_pod(&replica).await;
    assert_eq!(first.eligibility, Eligibility::Deferred);
    assert_eq!(second.eligibility, Eligibility::Matched);
    assert!(Arc::ptr_eq(&first.pools, &second.pools));
    assert_eq!(
        second.only_pool(0),
        &PoolMatch::Selected {
            matched: vec![1],
            deferred: vec![0]
        }
    );
    // Only the branch that still depends on the node hostname fits the larger pod.
    assert_eq!(
        batch.match_pod(&larger).await.eligibility,
        Eligibility::Deferred
    );
    assert_eq!((batch.stats().hits, batch.stats().checks), (2, 2));
}

#[tokio::test]
async fn empty_matches_are_cached_and_unrestricted_pods_still_check_taints() {
    let pool: NodePool = serde_saphyr::from_str(sample!("nodepool.yaml")).unwrap();
    let mut dedicated = pool.clone();
    dedicated.spec.node =
        Some(serde_saphyr::from_str("taints: [{key: dedicated, effect: NoSchedule}]").unwrap());
    let machines = machines();
    let indices = [OnceCell::new(), OnceCell::new()];
    let pools = [
        view(&dedicated, &machines, &indices[0]),
        view(&pool, &machines, &indices[1]),
    ];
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
    assert_eq!(batch.match_pod(&any).await.only_pool(1), &PoolMatch::All);
    let stats = batch.stats();
    assert_eq!((batch.cached_groups(), stats.hits, stats.checks), (2, 1, 0));

    let mut uncached = BatchMatches::new(&pools, 0);
    assert_eq!(uncached.match_pod(&any).await.only_pool(1), &PoolMatch::All);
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
    let index = OnceCell::new();
    let pools = [view(&pool, &machines, &index)];
    let mut batch = BatchMatches::new(&pools, usize::MAX);

    for (spec, matched) in pods.iter().zip([vec![0, 3], vec![1, 2]]) {
        let result = batch.match_pod(spec).await;
        let PoolMatch::Indexed(mask) = result.only_pool(0) else {
            panic!("expected one indexed pool");
        };
        assert_eq!(mask.iter().collect::<Vec<_>>(), matched);
    }
    assert_eq!((batch.cached_groups(), batch.stats().hits), (2, 0));
}

#[tokio::test]
async fn pool_labels_prune_only_conflicting_affinity_branches_before_indexing() {
    let pool: NodePool = serde_saphyr::from_str(sample!("nodepool.yaml")).unwrap();
    let machines = machines();
    let index = OnceCell::new();
    let pools = [view(&pool, &machines, &index)];
    let spec = r#"
containers: []
nodeSelector: {kaptain.sh/nodepool: general-on-demand}
affinity:
  nodeAffinity:
    requiredDuringSchedulingIgnoredDuringExecution:
      nodeSelectorTerms:
      - matchExpressions:
        - {key: example.com/team, operator: In, values: [build]}
        - {key: kubernetes.io/arch, operator: In, values: [amd64]}
      - matchExpressions:
        - {key: example.com/team, operator: In, values: [platform]}
"#;
    let accepted = serde_saphyr::from_str(spec).unwrap();
    let wrong_pool = serde_saphyr::from_str(&spec.replace("general-on-demand", "gpu")).unwrap();
    let wrong_team = serde_saphyr::from_str(&spec.replace("platform", "other")).unwrap();
    let mut batch = BatchMatches::new(&pools, usize::MAX);
    assert_eq!(
        batch.match_pod(&accepted).await.only_pool(0),
        &PoolMatch::All
    );
    for rejected in [&wrong_pool, &wrong_team] {
        assert_eq!(
            batch.match_pod(rejected).await.eligibility,
            Eligibility::Rejected
        );
    }
    assert!(!index.initialized());
    assert_eq!(batch.stats().checks, 0);
}

#[tokio::test]
async fn indexed_ids_agree_with_direct_matching_across_word_boundaries() {
    let pool: NodePool = serde_saphyr::from_str(sample!("nodepool.yaml")).unwrap();
    let mut types = vec![machine(ARCH_AMD64, "us-east-1a", CapacityType::Spot); 130];
    for (i, ty) in types.iter_mut().enumerate() {
        ty.labels
            .insert(LABEL_INSTANCE_TYPE.into(), format!("type-{i}"));
        if i.is_multiple_of(3) {
            ty.labels.remove(LABEL_ARCH);
        } else if i.is_multiple_of(2) {
            ty.labels.insert(LABEL_ARCH.into(), ARCH_ARM64.into());
        } else {
            ty.labels.insert(
                "example.kaptain.sh/instance-family".into(),
                "general".into(),
            );
        }
    }
    let pairs: Vec<_> = (0..types.len()).rev().map(|i| (i, 0)).collect();
    let index = OnceCell::new();
    let view = PoolView {
        pool: &pool,
        types: &types,
        indices: &pairs,
        index: &index,
        overhead: None,
        budget: PoolBudget::default(),
    };
    let pools = [view];
    for (expressions, checks) in [
        (
            "{key: kubernetes.io/arch, operator: In, values: [amd64]}",
            0,
        ),
        (
            "{key: kubernetes.io/arch, operator: NotIn, values: [amd64, arm64]}",
            0,
        ),
        ("{key: kubernetes.io/arch, operator: Exists}", 0),
        ("{key: kubernetes.io/arch, operator: DoesNotExist}", 0),
        (
            "{key: example.kaptain.sh/instance-family, operator: In, values: [general]}",
            130,
        ),
        (
            "{key: node.kubernetes.io/instance-type, operator: In, values: [type-0, type-65, type-66, type-129]}",
            0,
        ),
        (
            "{key: node.kubernetes.io/instance-type, operator: In, values: [type-65]}",
            1,
        ),
        (
            "{key: node.kubernetes.io/instance-type, operator: In, values: [type-0, type-65]}",
            0,
        ),
        (
            "{key: kubernetes.io/arch, operator: In, values: [amd64]}, {key: kaptain.sh/instance-cpu, operator: Gt, values: ['1']}",
            43,
        ),
    ] {
        let spec: PodSpec = serde_saphyr::from_str(&format!(
            r#"
containers: []
nodeSelector: {{kaptain.sh/capacity-type: spot}}
affinity:
  nodeAffinity:
    requiredDuringSchedulingIgnoredDuringExecution:
      nodeSelectorTerms:
      - matchExpressions: [{expressions}]
"#
        ))
        .unwrap();
        let constraints = PodConstraints::new(&spec);
        let expected: Vec<_> = (0..pairs.len())
            .filter(|&id| constraints.evaluate(view, id) == Eligibility::Matched)
            .collect();
        let mut batch = BatchMatches::new(&pools, usize::MAX);
        let result = batch.match_pod(&spec).await;
        match result.only_pool(0) {
            PoolMatch::Indexed(mask) => {
                assert_eq!(mask.iter().collect::<Vec<_>>(), expected, "{expressions}");
            }
            PoolMatch::Selected { matched, deferred } if deferred.is_empty() => {
                assert_eq!(matched, &expected, "{expressions}");
            }
            other => panic!("unexpected matches for {expressions}: {other:?}"),
        }
        if expected.len() <= 2 {
            assert_eq!(batch.stats().fit_scans, 0, "{expressions}");
        }
        assert_eq!(batch.stats().checks, checks, "{expressions}");
    }
}

#[tokio::test]
async fn capacity_masks_are_shared_across_constraints_without_mixing_request_sizes() {
    let pod = |cpu: &str, arch: &str| -> PodSpec {
        serde_saphyr::from_str(&format!(
            r#"
containers:
- name: app
  resources:
    requests:
      cpu: "{cpu}"
nodeSelector:
  kubernetes.io/arch: {arch}
"#
        ))
        .unwrap()
    };
    let small = pod("1930m", ARCH_AMD64);
    let large = pod("2", ARCH_AMD64);
    let other = pod("2000m", ARCH_ARM64);
    let pool: NodePool = serde_saphyr::from_str(sample!("nodepool.yaml")).unwrap();
    let mut types = machines();
    types[1].allocatable.insert(RESOURCE_CPU.into(), 3930);
    types[2].allocatable.insert(RESOURCE_CPU.into(), 3930);
    types[2].allocatable.insert(RESOURCE_PODS.into(), 0);
    let index = OnceCell::new();
    let pools = [view(&pool, &types, &index)];
    let mut batch = BatchMatches::new(&pools, usize::MAX);
    for (spec, expected) in [(&small, vec![0, 1]), (&large, vec![1])] {
        let result = batch.match_pod(spec).await;
        let PoolMatch::Indexed(mask) = result.only_pool(0) else {
            panic!("expected an intersection of architecture and capacity");
        };
        assert_eq!(mask.iter().collect::<Vec<_>>(), expected);
    }
    assert_eq!(
        batch.match_pod(&other).await.eligibility,
        Eligibility::Rejected
    );
    assert_eq!((batch.cached_groups(), batch.stats().fit_scans), (2, 2));
    let mut uncached = BatchMatches::new(&pools, 0);
    assert_eq!(
        uncached.match_pod(&large).await.pools,
        batch.match_pod(&large).await.pools
    );
    assert_eq!(uncached.stats().cache_bytes, 0);
}

#[tokio::test]
async fn unknown_storage_defers_only_otherwise_viable_offerings() {
    let spec: PodSpec = serde_saphyr::from_str(
        r#"
containers:
- name: worker
  resources: {requests: {ephemeral-storage: 10Gi}, limits: {nvidia.com/gpu: "1"}}
"#,
    )
    .unwrap();
    let pool: NodePool = serde_saphyr::from_str(sample!("nodepool.yaml")).unwrap();
    let mut types = machines();
    types[0].allocatable.insert(RESOURCE_NVIDIA_GPU.into(), 1);
    types[1].allocatable.insert(RESOURCE_NVIDIA_GPU.into(), 1);
    types[1]
        .allocatable
        .insert(RESOURCE_EPHEMERAL_STORAGE.into(), 9 << 30);
    let index = OnceCell::new();
    let pools = [view(&pool, &types, &index)];
    let result = BatchMatches::new(&pools, 0).match_pod(&spec).await;
    assert_eq!(result.eligibility, Eligibility::Deferred);
    assert_eq!(
        result.only_pool(0),
        &PoolMatch::Selected {
            matched: vec![],
            deferred: vec![0]
        }
    );
}
