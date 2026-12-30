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

use k8s_openapi::api::apps::v1::DaemonSetSpec;
use k8s_openapi::api::core::v1::{PodSpec, PodTemplateSpec};
use k8s_openapi::apimachinery::pkg::api::resource::Quantity;
use kaptain_api::core::v1alpha1::node_pool::{PoolLimits, RequirementOperator};

use super::*;
use crate::labels::{ARCH_AMD64, LABEL_ARCH, LABEL_INSTANCE_CPU, LABEL_INSTANCE_TYPE};
use crate::model::Eligibility;
use crate::model::instance_type::{Capacity, HourlyPrice, Offering};
use crate::model::resources::{RESOURCE_CPU, RESOURCE_PODS};
use crate::scheduling::BatchMatches;

fn pool() -> NodePool {
    serde_saphyr::from_str(sample!("nodepool.yaml")).unwrap()
}

fn budget(pool: &NodePool) -> PoolBudget {
    PoolResources::default()
        .remaining(pool.spec.limits.as_ref())
        .unwrap()
}

fn machines() -> Arc<[InstanceType]> {
    let machine = InstanceType {
        name: "m6i.large".into(),
        labels: [
            (LABEL_ARCH.into(), ARCH_AMD64.into()),
            (LABEL_INSTANCE_TYPE.into(), "m6i.large".into()),
            (LABEL_INSTANCE_CPU.into(), "2".into()),
        ]
        .into(),
        capacity: Capacity::new(2, 7680),
        allocatable: [(RESOURCE_PODS.into(), 1)].into(),
        offerings: vec![
            Offering {
                zone: "us-east-1a".into(),
                capacity_type: CapacityType::Spot,
                price: None,
            },
            Offering {
                zone: "us-east-1b".into(),
                capacity_type: CapacityType::OnDemand,
                price: Some(HourlyPrice(50_000)),
            },
        ],
    };
    let mut other = machine.clone();
    other.name = "c6i.large".into();
    other
        .labels
        .insert(LABEL_INSTANCE_TYPE.into(), other.name.clone());
    Arc::from([machine, other])
}

#[test]
fn pools_share_machines_without_crossing_zones_or_purchase_options() {
    let types = machines();
    let mut demand = pool();
    demand
        .spec
        .requirements
        .retain(|r| r.key != LABEL_CAPACITY_TYPE);
    let mut spot = demand.clone();
    spot.metadata.name = Some("spot".into());
    spot.spec.requirements.push(Requirement {
        key: LABEL_CAPACITY_TYPE.into(),
        operator: RequirementOperator::In,
        values: vec!["spot".into()],
    });

    let demand = Arc::new(demand);
    let a = PoolCandidates::resolve(
        demand.clone(),
        types.clone(),
        None,
        PoolResources::default(),
    );
    let b = PoolCandidates::resolve(
        Arc::new(spot.clone()),
        types.clone(),
        None,
        PoolResources::default(),
    );
    assert_eq!(
        a.view().offerings().collect::<Vec<_>>(),
        [(&types[0], &types[0].offerings[1])]
    );
    assert_eq!(
        b.view().offerings().collect::<Vec<_>>(),
        [(&types[0], &types[0].offerings[0])]
    );

    // A refreshed catalog can drop a previously eligible machine.
    let refreshed = PoolCandidates::resolve(
        demand,
        Arc::from([types[1].clone()]),
        Some(a),
        PoolResources::default(),
    );
    assert_eq!(refreshed.view().offerings().len(), 0);

    // A pool edit must not invent a Spot offering in the On-Demand-only zone.
    let zone = spot
        .spec
        .requirements
        .iter_mut()
        .find(|r| r.key == LABEL_ZONE)
        .unwrap();
    zone.values = vec!["us-east-1b".into()];
    let updated = PoolCandidates::resolve(Arc::new(spot), types, Some(b), PoolResources::default());
    assert_eq!(updated.view().offerings().len(), 0);
}

#[test]
fn requirements_use_pool_labels_without_overriding_machine_properties() {
    let mut pool = pool();
    let types = machines();
    let rules = &mut pool.spec.requirements;
    for (key, operator, value) in [
        ("example.com/team", RequirementOperator::In, "platform"),
        ("missing", RequirementOperator::NotIn, "test"),
    ] {
        rules.push(Requirement {
            key: key.into(),
            operator,
            values: vec![value.into()],
        });
    }
    for (key, operator) in [
        (LABEL_NODE_POOL, RequirementOperator::Exists),
        ("missing", RequirementOperator::DoesNotExist),
    ] {
        rules.push(Requirement {
            key: key.into(),
            operator,
            values: vec![],
        });
    }
    assert_eq!(filter(&pool, &types, budget(&pool)).unwrap().len(), 1);
    pool.spec
        .node
        .as_mut()
        .unwrap()
        .labels
        .insert(LABEL_ARCH.into(), "arm64".into());
    assert!(filter(&pool, &types, budget(&pool)).unwrap().is_empty());
}

#[test]
fn numeric_requirements_distinguish_strict_and_inclusive_bounds() {
    let mut pool = pool();
    let types = machines();
    for (operator, bound, fits) in [
        (RequirementOperator::Gt, "1", true),
        (RequirementOperator::Gt, "2", false),
        (RequirementOperator::Gte, "2", true),
        (RequirementOperator::Lt, "3", true),
        (RequirementOperator::Lt, "2", false),
        (RequirementOperator::Lte, "2", true),
    ] {
        pool.spec.requirements = vec![Requirement {
            key: LABEL_INSTANCE_CPU.into(),
            operator,
            values: vec![bound.into()],
        }];
        assert_eq!(
            !filter(&pool, &types, budget(&pool)).unwrap().is_empty(),
            fits,
            "{:?}",
            pool.spec.requirements
        );
    }
}

#[test]
fn pool_limits_compare_whole_machine_capacity_across_quantity_units() {
    let mut pool = pool();
    let types = machines();
    for (nodes, cpu, memory, fits) in [
        (1, "2000m", "7.5Gi", true),
        (1, "2e0", "8.05306368G", true),
        (1, "1e2147483647", "1Ei", true),
        (1, "1999m", "8Gi", false),
        (1, "2", "7679Mi", false),
        (0, "2", "8Gi", false),
    ] {
        pool.spec.limits = Some(PoolLimits {
            nodes: Some(nodes),
            cpu: Some(Quantity(cpu.into())),
            memory: Some(Quantity(memory.into())),
        });
        assert_eq!(
            !filter(&pool, &types, budget(&pool)).unwrap().is_empty(),
            fits,
            "{nodes} {cpu} {memory}"
        );
    }
}

#[test]
fn invalid_limits_and_reserved_labels_are_reported() {
    let mut pool = pool();
    pool.spec.limits = Some(PoolLimits {
        cpu: Some(Quantity("1e2147483648".into())),
        ..Default::default()
    });
    assert!(matches!(
        PoolResources::default().remaining(pool.spec.limits.as_ref()),
        Err(PoolError::InvalidLimit {
            resource: RESOURCE_CPU,
            ..
        })
    ));
    pool.spec.limits = None;
    for key in [LABEL_CAPACITY_TYPE, "example.kaptain.sh/instance-family"] {
        pool.spec.node.as_mut().unwrap().labels = [(key.into(), "value".into())].into();
        assert!(matches!(
            filter(&pool, &[], PoolBudget::default()),
            Err(PoolError::ReservedLabel(label)) if label == key
        ));
    }
}

#[tokio::test]
async fn offering_index_follows_the_filtered_pool_snapshot() {
    let mut pool = pool();
    pool.spec.limits = Some(PoolLimits {
        nodes: Some(2),
        ..Default::default()
    });
    let pool = Arc::new(pool);
    let types = machines();
    let spec = PodSpec {
        node_selector: Some([(LABEL_INSTANCE_TYPE.into(), "m6a.large".into())].into()),
        ..Default::default()
    };
    let first =
        PoolCandidates::resolve(pool.clone(), types.clone(), None, PoolResources::default());
    let result = BatchMatches::new(&[first.view()], 0).match_pod(&spec).await;
    assert_eq!(result.eligibility, Eligibility::Rejected);
    let usage = PoolResources::from_machine("worker", None, None);
    let cached = PoolCandidates::resolve(pool.clone(), types.clone(), Some(first), usage);
    assert!(cached.index.initialized());
    assert_eq!(cached.view().budget.nodes, 1);

    let mut replacement = types[0].clone();
    replacement.name = "m6a.large".into();
    replacement
        .labels
        .insert(LABEL_INSTANCE_TYPE.into(), replacement.name.clone());
    let refreshed = PoolCandidates::resolve(pool, Arc::from([replacement]), Some(cached), usage);
    assert_eq!(refreshed.view().offerings().len(), 1);
    let result = BatchMatches::new(&[refreshed.view()], 0)
        .match_pod(&spec)
        .await;
    assert_eq!(result.eligibility, Eligibility::Matched);
}

fn daemon(spec: &str) -> Arc<DaemonSet> {
    Arc::new(DaemonSet {
        spec: Some(DaemonSetSpec {
            template: PodTemplateSpec {
                spec: Some(serde_saphyr::from_str(spec).unwrap()),
                ..Default::default()
            },
            ..Default::default()
        }),
        ..Default::default()
    })
}

#[tokio::test]
async fn daemon_overhead_distinguishes_offerings_of_one_machine() {
    let pool = pool();
    let mut machine = machines()[0].clone();
    machine.offerings[0].capacity_type = CapacityType::OnDemand;
    machine.allocatable = [(RESOURCE_CPU.into(), 1000), (RESOURCE_PODS.into(), 4)].into();
    let mut candidates = PoolCandidates::resolve(
        Arc::new(pool),
        Arc::from([machine]),
        None,
        PoolResources::default(),
    );
    let common = daemon("containers: [{name: agent, resources: {requests: {cpu: 100m}}}]");
    let zonal = |cpu: &str| {
        daemon(&format!(
            r#"
nodeSelector: {{topology.kubernetes.io/zone: us-east-1a}}
containers:
- name: agent
  resources:
    requests:
      cpu: {cpu}
"#,
        ))
    };
    let mut sets = [zonal("150m"), common, zonal("250m")];
    candidates
        .reserve_daemons(&mut DaemonSets::new(&mut sets, &[]))
        .await;

    let any: PodSpec =
        serde_saphyr::from_str("containers: [{name: app, resources: {requests: {cpu: 600m}}}]")
            .unwrap();
    let zonal = PodSpec {
        node_selector: Some(
            [
                (LABEL_ZONE.into(), "us-east-1a".into()),
                (LABEL_INSTANCE_TYPE.into(), "m6i.large".into()),
            ]
            .into(),
        ),
        ..any.clone()
    };
    let exact = PodSpec {
        resources: Some(serde_saphyr::from_str("requests: {cpu: 500m}").unwrap()),
        ..zonal.clone()
    };
    let pools = [candidates.view()];
    let mut batch = BatchMatches::new(&pools, usize::MAX);
    // The dense scan can use 1b. The instance type index narrows the next two checks to 1a.
    assert_eq!(
        batch.match_pod(&any).await.eligibility,
        Eligibility::Matched
    );
    assert_eq!(
        batch.match_pod(&zonal).await.eligibility,
        Eligibility::Rejected
    );
    assert_eq!(
        batch.match_pod(&exact).await.eligibility,
        Eligibility::Matched
    );
}

#[tokio::test]
async fn daemon_changes_refresh_pod_slots_on_a_cached_tainted_pool() {
    let mut pool = pool();
    pool.spec.node =
        Some(serde_saphyr::from_str("taints: [{key: ci, effect: NoSchedule}]").unwrap());
    let pool = Arc::new(pool);
    let types = machines();
    let mut candidates =
        PoolCandidates::resolve(pool.clone(), types.clone(), None, PoolResources::default());
    let spec = "containers: []\ntolerations: [{key: ci, operator: Exists}]";
    let pod = serde_saphyr::from_str(spec).unwrap();
    let mut previous = Vec::new();
    let tolerated = daemon(spec);
    let mut status_only = tolerated.clone();
    Arc::make_mut(&mut status_only).status = Some(Default::default());
    let pending = daemon(&format!(
        "{spec}\nnodeSelector: {{kubernetes.io/hostname: worker}}"
    ));
    for (mut sets, changed, expected) in [
        (vec![daemon("containers: []")], true, Eligibility::Matched),
        (vec![tolerated], true, Eligibility::Rejected),
        (vec![status_only], false, Eligibility::Rejected),
        (vec![pending], true, Eligibility::Deferred),
        (vec![], true, Eligibility::Matched),
    ] {
        candidates = PoolCandidates::resolve(
            pool.clone(),
            types.clone(),
            Some(candidates),
            PoolResources::default(),
        );
        let mut daemons = DaemonSets::new(&mut sets, &previous);
        assert_eq!(daemons.changed, changed);
        candidates.reserve_daemons(&mut daemons).await;
        let result = BatchMatches::new(&[candidates.view()], 0)
            .match_pod(&pod)
            .await;
        assert_eq!(result.eligibility, expected);
        previous = sets;
    }
}

#[test]
fn pool_quota_tracks_whole_machines_and_recovers_with_the_cached_catalog() {
    let mut pool = pool();
    pool.spec.limits = Some(serde_saphyr::from_str("{nodes: 2, cpu: '4', memory: 15Gi}").unwrap());
    let pool = Arc::new(pool);
    let types = machines();
    let mut cached = None;
    for (capacity, count, allowed) in [
        ("{cpu: '2', memory: 7680Mi}", 1, true),
        ("{cpu: 2001m, memory: 7Gi}", 1, false),
        ("{cpu: '1', memory: 7681Mi}", 1, false),
        ("{cpu: '1', memory: 1Gi}", 2, false),
        ("{}", 1, false),
        ("{}", 0, true),
    ] {
        let mut usage = PoolResources::default();
        let capacity = serde_saphyr::from_str(capacity).unwrap();
        let machine = PoolResources::from_machine("worker", Some(&capacity), None);
        for _ in 0..count {
            usage.charge(machine);
        }
        let candidates = PoolCandidates::resolve(pool.clone(), types.clone(), cached, usage);
        assert_eq!(candidates.view().offerings().len() > 0, allowed);
        cached = Some(candidates);
    }
}
