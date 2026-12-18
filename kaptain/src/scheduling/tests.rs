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

fn scan(spec: &str, node: &str) -> Vec<(usize, Eligibility)> {
    let spec: PodSpec = serde_saphyr::from_str(spec).unwrap();
    let mut pool: NodePool = serde_saphyr::from_str(sample!("nodepool.yaml")).unwrap();
    pool.spec.node = Some(serde_saphyr::from_str(node).unwrap());
    let machines = [
        machine(ARCH_AMD64, "us-east-1a", CapacityType::Spot),
        machine(ARCH_AMD64, "us-east-1b", CapacityType::OnDemand),
        machine(ARCH_ARM64, "us-east-1a", CapacityType::Spot),
    ];
    let offerings = machines.iter().map(|m| (m, &m.offerings[0]));
    PodConstraints::new(&spec)
        .scan(&pool, offerings)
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
