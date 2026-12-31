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
use crate::model::instance_type::CapacityType;
use crate::scheduling::needs_topology;

fn soft(name: &str) -> Pod {
    let mut pod = with_zone(name, None);
    let spec = pod.spec.as_mut().unwrap();
    for rule in spec.topology_spread_constraints.iter_mut().flatten() {
        rule.when_unsatisfiable = "ScheduleAnyway".into();
    }
    assert!(!needs_topology(spec));
    pod
}

async fn pack<'a>(
    pods: &[&'a Pod],
    pools: &[PoolView<'_>],
    residents: &[&Pod],
    east_slots: i64,
) -> Plan<'a> {
    let anti = AntiAffinity::default();
    let nodes = [worker("west"), worker("east")];
    let instances = [launching("starting")];
    let hosts = PodHosts::new(&nodes, &instances);
    let free = || Allocatable::from([(RESOURCE_PODS.into(), east_slots)]);
    let mut placement = PlacementBatch {
        hosts: &hosts,
        reserved: 0,
        ready: &mut HashMap::from([("east".into(), free())]),
        in_flight: &mut HashMap::from([("starting".into(), free())]),
        anti_affinity: &anti,
    }
    .place(pods.iter().map(|&p| (p, None)), usize::MAX)
    .await;
    let mut plan = BatchMatches::new(pools, usize::MAX)
        .pack(std::mem::take(&mut placement.unplaced), &anti)
        .await;
    plan.prefer_spread(
        pools,
        &hosts,
        &placement,
        residents.iter().map(|&p| (p, None)),
    )
    .await
    .unwrap();
    plan
}

fn zone_pool(zones: &[&str]) -> ZonePool {
    let mut pool = ZonePool::new("east", 1, 10);
    for &zone in zones {
        let mut offer = pool.machine.offerings[0].clone();
        offer.zone = zone.into();
        pool.machine.offerings.push(offer);
    }
    pool
}

#[tokio::test]
async fn soft_spread_preserves_price_and_capacity_fallbacks() {
    let pending = soft("pending");
    let mut existing = replica("current");
    existing.spec.as_mut().unwrap().node_name = Some("east".into());
    let mut old = replica("old");
    old.spec.as_mut().unwrap().node_name = Some("west".into());
    old.labels_mut().insert("revision".into(), "v0".into());
    for (price, mixed, prefer) in [
        (Some(10), false, true),
        (Some(11), false, false),
        (None, false, false),
        (Some(10), true, false),
    ] {
        let mut pool = zone_pool(&["west"]);
        let offers = &mut pool.machine.offerings;
        offers[1].price = price.map(HourlyPrice);
        if mixed {
            for mut offer in offers.clone() {
                offer.capacity_type = CapacityType::OnDemand;
                offers.push(offer);
            }
        }
        let ids = [(0, 0), (0, 1), (0, 2), (0, 3)];
        let pools = [PoolView {
            indices: &ids[..pool.machine.offerings.len()],
            ..pool.view()
        }];
        let plan = pack(&[&pending], &pools, &[&existing, &old], 0).await;
        let (spec, _) = plan.nodes[0].to_spec(&pools);
        assert_eq!(
            spec.requirements
                .iter()
                .find(|r| r.key == LABEL_ZONE)
                .unwrap()
                .values,
            ["east", "west"]
        );
        assert_eq!(spec.preferred_requirements.len(), usize::from(prefer));
        if prefer {
            assert_eq!(spec.preferred_requirements[0].key, LABEL_ZONE);
            assert_eq!(spec.preferred_requirements[0].values, ["west"]);
        }
    }
}

#[tokio::test]
async fn soft_spread_counts_packed_replicas_without_splitting_nodes() {
    let mut pool = zone_pool(&["west"]);
    pool.machine.allocatable.insert(RESOURCE_PODS.into(), 2);
    let pools = [PoolView {
        indices: &[(0, 0), (0, 1)],
        budget: PoolBudget {
            nodes: 2,
            cores: 2,
            memory_mib: 2048,
        },
        ..pool.view()
    }];
    let mut pods = ["a", "b", "c", "d"].map(soft);
    let plan = pack(&pods.each_ref(), &pools, &[], 0).await;
    assert_eq!(plan.nodes.len(), 2);
    for (node, zone) in plan.nodes.iter().zip(["east", "west"]) {
        assert_eq!(node.pods.len(), 2);
        assert_eq!(
            node.to_spec(&pools).0.preferred_requirements[0].values,
            [zone]
        );
    }

    // A later pod pins the whole first node. Count both replicas before the next choice.
    pods[1].spec.as_mut().unwrap().node_selector =
        Some([(LABEL_ZONE.into(), "east".into())].into());
    let mut resident = replica("running");
    resident.spec.as_mut().unwrap().node_name = Some("west".into());
    let plan = pack(&pods.each_ref(), &pools, &[&resident], 0).await;
    assert_eq!(plan.nodes.len(), 2);
    assert!(
        plan.nodes[0]
            .to_spec(&pools)
            .0
            .preferred_requirements
            .is_empty()
    );
    assert_eq!(
        plan.nodes[1].to_spec(&pools).0.preferred_requirements[0].values,
        ["west"]
    );
}

#[tokio::test]
async fn soft_spread_counts_ready_and_launching_peers_in_the_same_batch() {
    let pool = zone_pool(&["west"]);
    let pools = [PoolView {
        indices: &[(0, 0), (0, 1)],
        ..pool.view()
    }];
    let mut resident = web_pod("running");
    resident.spec.as_mut().unwrap().node_name = Some("west".into());
    // Both peers land in east, one Ready and one InFlight. Missing either gives a tie.
    let pods = [web_pod("first"), web_pod("second"), soft("pending")];
    let plan = pack(&pods.each_ref(), &pools, &[&resident], 1).await;
    assert_eq!(plan.nodes.len(), 1);
    assert_eq!(
        plan.nodes[0].to_spec(&pools).0.preferred_requirements[0].values,
        ["west"]
    );
}

#[tokio::test]
async fn soft_spread_keeps_only_tied_best_zones() {
    let pool = zone_pool(&["west", "north"]);
    let pools = [PoolView {
        indices: &[(0, 0), (0, 1), (0, 2)],
        ..pool.view()
    }];
    let pending = soft("pending");
    let mut resident = web_pod("running");
    resident.spec.as_mut().unwrap().node_name = Some("east".into());
    let plan = pack(&[&pending], &pools, &[&resident], 0).await;
    assert_eq!(
        plan.nodes[0].to_spec(&pools).0.preferred_requirements[0].values,
        ["north", "west"]
    );
    let tied = pack(&[&pending], &pools, &[], 0).await;
    assert!(tied.nodes[0].preference.is_none());
}
