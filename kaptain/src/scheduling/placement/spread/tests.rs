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

use std::collections::HashMap;
use std::sync::Arc;

use k8s_openapi::api::core::v1::{Node, TopologySpreadConstraint};
use kaptain_api::core::v1alpha1::{NodeInstance, NodePool};
use kube::ResourceExt;
use tokio::sync::OnceCell;

use super::*;
use crate::labels::{LABEL_HOSTNAME, LABEL_ZONE};
use crate::model::instance_type::InstanceType;
use crate::model::resources::{Allocatable, RESOURCE_PODS};
use crate::scheduling::{AntiAffinity, PoolBudget};

fn replica(name: &str) -> Pod {
    let mut pod: Pod = serde_saphyr::from_str(
        r#"
metadata: {namespace: default, labels: {app: web, revision: v1}}
spec:
  containers: []
  topologySpreadConstraints:
    - topologyKey: topology.kubernetes.io/zone
      maxSkew: 1
      whenUnsatisfiable: DoNotSchedule
      labelSelector: {matchLabels: {app: web}}
      matchLabelKeys: [revision]
"#,
    )
    .unwrap();
    pod.metadata.name = Some(name.into());
    pod
}

fn worker(zone: &str) -> Arc<Node> {
    let mut node = Node::default();
    node.metadata.name = Some(zone.into());
    node.labels_mut().insert(LABEL_ZONE.into(), zone.into());
    Arc::new(node)
}

fn launching(name: &str) -> Arc<NodeInstance> {
    let mut ni: NodeInstance = serde_saphyr::from_str(
        r#"
metadata: {}
spec:
  templateRef: {group: aws.kaptain.sh, kind: AWSNodeTemplate, name: default}
  requirements: [{key: topology.kubernetes.io/zone, operator: In, values: [east]}]
"#,
    )
    .unwrap();
    ni.metadata.name = Some(name.into());
    Arc::new(ni)
}

fn slots(count: i64) -> HashMap<String, Allocatable> {
    ["east", "west"]
        .map(|name| (name.to_owned(), [(RESOURCE_PODS.into(), count)].into()))
        .into()
}

fn rule(pod: &mut Pod) -> &mut TopologySpreadConstraint {
    &mut pod
        .spec
        .as_mut()
        .unwrap()
        .topology_spread_constraints
        .as_mut()
        .unwrap()[0]
}

#[tokio::test]
async fn zone_spread_pins_new_nodes_and_retries_a_pv_after_an_empty_zone_opens() {
    let pool: NodePool = serde_saphyr::from_str(sample!("nodepool.yaml")).unwrap();
    let mut machine = InstanceType::test_machine();
    machine.offerings[0].price = Some(HourlyPrice(1));
    let mut west = machine.offerings[0].clone();
    west.zone = "west".into();
    machine.offerings.push(west);
    let pools = [PoolView {
        pool: &pool,
        budget: PoolBudget {
            nodes: 2,
            cores: 2,
            memory_mib: 2048,
        },
        types: &[machine],
        index: &OnceCell::new(),
        overhead: None,
        indices: &[(0, 0), (0, 1)],
    }];
    let pv = VolumeTopology {
        selectors: serde_saphyr::from_str(
            "- nodeSelectorTerms: [{matchExpressions: [{key: disk.example.com/zone, operator: In, values: [east]}]}]",
        ).unwrap(),
        aliases: &[("disk.example.com/zone", LABEL_ZONE)],
    };
    let mut bound = replica("running");
    bound.spec.as_mut().unwrap().node_name = Some("east".into());
    let pinned = replica("pinned");
    let flexible = replica("flexible");
    // Shares the flexible pod's normalized key, but cannot launch on a new node.
    let mut fixed = replica("fixed");
    fixed.spec.as_mut().unwrap().node_selector =
        Some([(LABEL_HOSTNAME.into(), "existing".into())].into());
    rule(&mut fixed).node_affinity_policy = Some("Ignore".into());
    for limit in [None, Some(HourlyPrice(5))] {
        let (placement, plan) = PlacementBatch {
            nodes: &[worker("east")],
            instances: &[],
            ready: &mut HashMap::new(),
            in_flight: &mut HashMap::new(),
            anti_affinity: &AntiAffinity::default(),
        }
        .place_with_spread(
            [(&pinned, Some(&pv)), (&fixed, None), (&flexible, None)].into_iter(),
            [(&bound, None)].into_iter(),
            &pools,
            usize::MAX,
            limit,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(placement.deferred, 1);
        assert_eq!(plan.nodes.len(), 2);
        for node in plan.nodes {
            let (spec, _) = node.to_spec(&pools);
            let zone = spec
                .requirements
                .iter()
                .find(|r| r.key == LABEL_ZONE)
                .unwrap();
            assert_eq!(
                zone.values,
                [if node.pods == [&pinned] {
                    "east"
                } else {
                    "west"
                }]
            );
        }
    }
}

#[tokio::test]
async fn zone_spread_counts_nominations_and_ignores_other_revisions_and_namespaces() {
    let mut old = replica("old");
    old.labels_mut().insert("revision".into(), "v0".into());
    old.spec.as_mut().unwrap().node_name = Some("west".into());
    let mut foreign = replica("foreign");
    foreign.metadata.namespace = Some("other".into());
    foreign.spec.as_mut().unwrap().node_name = Some("west".into());
    let reserved = replica("nominated");
    // The node registered before status.nodeName. Only its provider ID
    // identifies the zone of the nomination.
    let mut east = worker("east");
    Arc::make_mut(&mut east)
        .spec
        .get_or_insert_default()
        .provider_id = Some("test://worker".into());
    let mut pending = launching("pending");
    let ni = Arc::make_mut(&mut pending);
    ni.spec.requirements.clear();
    ni.status.get_or_insert_default().provider_id = Some("test://worker".into());
    let mut job = replica("job");
    rule(&mut job).min_domains = Some(3);
    let mut hostname = replica("host");
    rule(&mut hostname).topology_key = LABEL_HOSTNAME.into();
    let batch = PlacementBatch {
        nodes: &[east, worker("west")],
        instances: &[pending],
        ready: &mut slots(4),
        in_flight: &mut HashMap::from([("pending".to_owned(), [(RESOURCE_PODS.into(), 4)].into())]),
        anti_affinity: &AntiAffinity::default(),
    };
    let (placement, _) = batch
        .place_with_spread(
            [&job, &hostname].into_iter().map(|p| (p, None)),
            [(&reserved, Some("pending")), (&old, None), (&foreign, None)].into_iter(),
            &[],
            usize::MAX,
            None,
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!((placement.ready, placement.deferred), (1, 1));
    assert!(placement.ready_nodes.contains("west"));
}

#[tokio::test]
async fn zone_spread_inclusion_policies_change_counts_without_relaxing_placement() {
    let mut west = worker("west");
    Arc::make_mut(&mut west).spec = Some(
        serde_saphyr::from_str("taints: [{key: dedicated, value: batch, effect: NoSchedule}]")
            .unwrap(),
    );
    let nodes = [worker("east"), west];
    let mut bound = replica("running");
    bound.spec.as_mut().unwrap().node_name = Some("east".into());
    for (affinity, taints, fits) in [
        (None, None, true),
        (Some("Ignore"), None, false),
        (Some("Ignore"), Some("Honor"), true),
    ] {
        let mut job = replica("job");
        job.spec.as_mut().unwrap().node_selector =
            Some([(LABEL_ZONE.into(), "east".into())].into());
        rule(&mut job).node_affinity_policy = affinity.map(str::to_owned);
        rule(&mut job).node_taints_policy = taints.map(str::to_owned);
        let batch = PlacementBatch {
            nodes: &nodes,
            instances: &[],
            ready: &mut slots(2),
            in_flight: &mut HashMap::new(),
            anti_affinity: &AntiAffinity::default(),
        };
        let (result, _) = batch
            .place_with_spread(
                [(&job, None)].into_iter(),
                [(&bound, None)].into_iter(),
                &[],
                0,
                None,
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(result.ready_nodes.contains("east"), fits);
        assert_eq!(result.deferred, usize::from(!fits));
    }
}

#[tokio::test]
async fn zone_spread_preserves_the_only_ready_slot_for_a_pinned_pod() {
    let mut ordinary = replica("ordinary");
    ordinary.spec.as_mut().unwrap().topology_spread_constraints = None;
    ordinary.labels_mut().clear();
    let mut pinned = replica("pinned");
    pinned.spec.as_mut().unwrap().node_selector = Some([(LABEL_ZONE.into(), "east".into())].into());
    let (result, plan) = PlacementBatch {
        nodes: &[worker("east"), worker("west")],
        instances: &[],
        ready: &mut slots(1),
        in_flight: &mut HashMap::new(),
        anti_affinity: &AntiAffinity::default(),
    }
    .place_with_spread(
        [&ordinary, &pinned].into_iter().map(|p| (p, None)),
        std::iter::empty(),
        &[],
        usize::MAX,
        None,
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!((result.ready, result.deferred), (2, 0));
    assert!(plan.nodes.is_empty());
}

struct ZonePool {
    pool: NodePool,
    machine: InstanceType,
    index: OnceCell<crate::scheduling::OfferingIndex>,
}

impl ZonePool {
    fn new(zone: &str, priority: i32, price: u64) -> Self {
        let mut pool: NodePool = serde_saphyr::from_str(sample!("nodepool.yaml")).unwrap();
        pool.metadata.name = Some(zone.into());
        pool.spec.priority = priority;
        let mut machine = InstanceType::test_machine();
        machine.allocatable.insert(RESOURCE_PODS.into(), 1);
        machine.offerings[0].zone = zone.into();
        machine.offerings[0].price = Some(HourlyPrice(price));
        Self {
            pool,
            machine,
            index: OnceCell::new(),
        }
    }

    fn view(&self) -> PoolView<'_> {
        PoolView {
            pool: &self.pool,
            types: std::slice::from_ref(&self.machine),
            index: &self.index,
            indices: &[(0, 0)],
            overhead: None,
            budget: PoolBudget {
                nodes: 1,
                cores: 1,
                memory_mib: 1024,
            },
        }
    }
}

async fn launch<'a>(pods: &[&'a Pod], limit: Option<HourlyPrice>) -> (Placement<'a>, Plan<'a>) {
    let east = ZonePool::new("east", 100, 12);
    let west = ZonePool::new("west", 50, 6);
    PlacementBatch {
        nodes: &[],
        instances: &[],
        ready: &mut HashMap::new(),
        in_flight: &mut HashMap::new(),
        anti_affinity: &AntiAffinity::default(),
    }
    .place_with_spread(
        pods.iter().map(|&p| (p, None)),
        std::iter::empty(),
        &[east.view(), west.view()],
        usize::MAX,
        limit,
    )
    .await
    .unwrap()
    .unwrap()
}

#[tokio::test]
async fn zone_spread_cheaper_ranks_cost_before_pool_priority() {
    let pod = replica("web");
    for (limit, pool) in [
        (None, 0),
        (Some(HourlyPrice(10)), 1),
        (Some(HourlyPrice(15)), 1),
    ] {
        let (_, plan) = launch(&[&pod], limit).await;
        assert_eq!(plan.nodes[0].pool, pool);
    }
}

#[tokio::test]
async fn zone_spread_quota_failure_does_not_defer_an_independent_group() {
    let mut east = replica("east");
    east.spec.as_mut().unwrap().node_selector = Some([(LABEL_ZONE.into(), "east".into())].into());
    let mut blocked = east.clone();
    blocked.metadata.name = Some("blocked".into());
    let mut other = replica("other");
    other.metadata.namespace = Some("other".into());
    let (result, plan) = launch(&[&east, &blocked, &other], None).await;
    assert_eq!(result.deferred, 1);
    assert_eq!(plan.nodes.len(), 2);
    assert_eq!(plan.nodes[1].pods, [&other]);
    assert_eq!(plan.nodes[1].pool, 1);
}

#[tokio::test]
async fn zone_and_rack_must_match_the_same_offering_through_packing() {
    const RACK: &str = "example.com/rack";
    let mut pod = replica("pending");
    let mut rack = rule(&mut pod).clone();
    rack.topology_key = RACK.into();
    pod.spec
        .as_mut()
        .unwrap()
        .topology_spread_constraints
        .as_mut()
        .unwrap()
        .push(rack);
    let mut resident = replica("resident");
    resident.spec.as_mut().unwrap().node_name = Some("east".into());
    let mut node = worker("east");
    Arc::make_mut(&mut node)
        .labels_mut()
        .insert(RACK.into(), "a".into());

    // Only (west, b) satisfies both rules. Each cheaper offering violates one.
    let make_pool = |zone: &str, rack: &str, price| {
        let mut pool = ZonePool::new(zone, 10, price);
        pool.pool.metadata.name = Some(format!("{zone}-{rack}"));
        pool.pool
            .spec
            .node
            .as_mut()
            .unwrap()
            .labels
            .insert(RACK.into(), rack.into());
        pool
    };
    let east_b = make_pool("east", "b", 1);
    let west_a = make_pool("west", "a", 2);
    let west_b = make_pool("west", "b", 3);
    let pools = [east_b.view(), west_a.view(), west_b.view()];
    for (count, limit) in [(2, None), (3, None), (3, Some(HourlyPrice(5)))] {
        let (result, plan) = PlacementBatch {
            nodes: std::slice::from_ref(&node),
            instances: &[],
            ready: &mut HashMap::new(),
            in_flight: &mut HashMap::new(),
            anti_affinity: &AntiAffinity::default(),
        }
        .place_with_spread(
            [(&pod, None)].into_iter(),
            [(&resident, None)].into_iter(),
            &pools[..count],
            usize::MAX,
            limit,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(result.deferred, usize::from(count == 2));
        assert_eq!(plan.nodes.len(), usize::from(count == 3));
        if let Some(node) = plan.nodes.first() {
            assert_eq!(node.pool, 2);
        }
    }
}

#[tokio::test]
async fn hostname_spread_counts_selected_pods_without_their_own_rule() {
    let nodes = ["east", "west"].map(|name| {
        let mut node = worker(name);
        Arc::make_mut(&mut node)
            .labels_mut()
            .insert(LABEL_HOSTNAME.into(), name.into());
        node
    });
    let mut selected = replica("selected");
    selected.spec.as_mut().unwrap().topology_spread_constraints = None;
    let mut pod = replica("pending");
    rule(&mut pod).topology_key = LABEL_HOSTNAME.into();
    let (result, _) = PlacementBatch {
        nodes: &nodes,
        instances: &[],
        ready: &mut slots(2),
        in_flight: &mut HashMap::new(),
        anti_affinity: &AntiAffinity::default(),
    }
    .place_with_spread(
        [&selected, &pod].into_iter().map(|p| (p, None)),
        std::iter::empty(),
        &[],
        usize::MAX,
        None,
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(result.ready, 2);
    assert_eq!(result.ready_nodes.len(), 2);
}
