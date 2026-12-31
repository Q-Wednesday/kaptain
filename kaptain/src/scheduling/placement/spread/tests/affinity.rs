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
use crate::model::resources::RESOURCE_CPU;

const TWO_NODES: PoolBudget = PoolBudget {
    nodes: 2,
    cores: 2,
    memory_mib: 2048,
};

fn with_affinity(app: &str, terms: &str) -> Pod {
    let mut pod = web_pod(app);
    pod.labels_mut().insert("app".into(), app.into());
    let affinity = pod.spec.as_mut().unwrap().affinity.get_or_insert_default();
    affinity
        .pod_affinity
        .get_or_insert_default()
        .required_during_scheduling_ignored_during_execution =
        Some(serde_saphyr::from_str(terms).unwrap());
    pod
}

fn affinity_pod(app: &str, peer: &str, topology: &str, extra: &str) -> Pod {
    with_affinity(
        app,
        &format!(
            r#"
- topologyKey: {topology}
  labelSelector: {{matchLabels: {{app: {peer}}}}}
  {extra}
"#
        ),
    )
}

fn mixed_affinity(app: &str, key: &str) -> Pod {
    with_affinity(
        app,
        &format!(
            r#"
- topologyKey: {LABEL_ZONE}
  labelSelector: {{matchLabels: {{app: web}}}}
- topologyKey: {key}
  labelSelector: {{matchLabels: {{revision: v1}}}}
"#
        ),
    )
}

#[tokio::test]
async fn affinity_uses_the_peers_zone_across_pools_and_namespaces() {
    let mut peer = web_pod("web");
    peer.metadata.namespace = Some("other".into());
    peer.spec.as_mut().unwrap().node_name = Some("west".into());
    let east = ZonePool::new("east", 10, 1);
    let west = ZonePool::new("west", 10, 2);
    let pools = [east.view(), west.view()];
    for (scope, expected) in [
        ("", None),
        ("namespaces: [default, other]", Some(1)),
        ("namespaceSelector: {}", Some(1)),
        ("namespaceSelector: {matchLabels: {team: blue}}", None),
    ] {
        let api = affinity_pod("api", "web", LABEL_ZONE, scope);
        let (placed, plan) =
            place_in_zones(&[&api], &mut slots(0), &[(&peer, None)], &pools, 0).await;
        assert_eq!(plan.nodes.first().map(|node| node.pool), expected);
        assert_eq!(placed.deferred, usize::from(expected.is_none()));
    }
}

#[tokio::test]
async fn affinity_retries_same_batch_dependencies_but_does_not_bootstrap_cycles() {
    let api = affinity_pod("api", "web", LABEL_ZONE, "");
    let web = web_pod("web");
    for (pods, reserved) in [([&api, &web], 0), ([&web, &api], 0), ([&api, &web], 2)] {
        let (placed, _) = place_in_zones(&pods, &mut slots(2), &[], &[], reserved).await;
        assert_eq!(placed.ready, 2);
        assert_eq!(placed.ready_nodes.len(), 1);
    }
    let cycle = affinity_pod("web", "api", LABEL_HOSTNAME, "");
    for limit in [None, Some(HourlyPrice(20))] {
        let (placed, plan) = launch(&[&api, &cycle], limit).await;
        assert_eq!(placed.deferred, 2);
        assert!(plan.nodes.is_empty());
    }
}

fn two_zones(slots: i64) -> ZonePool {
    let mut pool = ZonePool::new("east", 10, 1);
    pool.machine.allocatable.insert(RESOURCE_PODS.into(), slots);
    let mut west = pool.machine.offerings[0].clone();
    west.zone = "west".into();
    west.price = Some(HourlyPrice(2));
    pool.machine.offerings.push(west);
    pool
}

#[tokio::test]
async fn self_affinity_pins_one_zone_and_cannot_restart_in_another() {
    let pool = two_zones(1);
    let pools = [PoolView {
        indices: &[(0, 0), (0, 1)],
        budget: TWO_NODES,
        ..pool.view()
    }];
    let a = affinity_pod("web", "web", LABEL_ZONE, "");
    let mut b = a.clone();
    b.metadata.name = Some("second".into());
    let (_, plan) = plan_replicas(&[&a, &b], &pools, None).await.unwrap();
    assert_eq!(plan.nodes.len(), 2);
    for node in plan.nodes {
        let (spec, _) = node.to_spec(&pools);
        let zone = spec
            .requirements
            .iter()
            .find(|r| r.key == LABEL_ZONE)
            .unwrap();
        assert_eq!(zone.values, ["east"]);
    }
    b.spec.as_mut().unwrap().node_selector = Some([(LABEL_ZONE.into(), "west".into())].into());
    let mut peer = web_pod("resident");
    peer.spec.as_mut().unwrap().node_name = Some("east".into());
    let (placed, plan) = place_in_zones(&[&b], &mut slots(1), &[(&peer, None)], &pools, 0).await;
    assert_eq!(placed.deferred, 1);
    assert!(plan.nodes.is_empty());
}

#[tokio::test]
async fn hostname_affinity_can_only_reuse_the_matching_plan() {
    let [api, web] = ["api", "web"].map(|app| mixed_affinity(app, LABEL_HOSTNAME));
    let mut pool = ZonePool::new("east", 10, 1);
    let cheaper = Some(HourlyPrice(3));
    // A split in the same zone is still invalid. Cheaper needs a complete plan.
    for (slots, limit, expected) in [
        (1, None, Some(1)),
        (1, cheaper, None),
        (2, None, Some(2)),
        (2, cheaper, Some(2)),
    ] {
        pool.machine.allocatable.insert(RESOURCE_PODS.into(), slots);
        let pools = [PoolView {
            budget: TWO_NODES,
            ..pool.view()
        }];
        let result = plan_replicas(&[&api, &web], &pools, limit).await;
        let placed = result.map(|(placement, plan)| {
            assert_eq!(plan.nodes.len(), 1);
            assert_eq!(placement.deferred + plan.nodes[0].pods.len(), 2);
            plan.nodes[0].pods.len()
        });
        assert_eq!(placed, expected);
    }
}

#[tokio::test]
async fn self_affinity_waits_for_an_unpinned_nomination_and_requires_a_target_label() {
    let web = web_pod("reserved");
    let mut instance = launching("pending");
    Arc::make_mut(&mut instance).spec.requirements.clear();
    let pending = affinity_pod("web", "web", LABEL_ZONE, "");
    let missing = affinity_pod("other", "other", "example.com/rack", "");
    let (placed, _) = place_in_zones(
        &[&pending, &missing],
        &mut slots(1),
        &[(&web, Some(&instance))],
        &[],
        0,
    )
    .await;
    assert_eq!(placed.deferred, 2);
}

#[tokio::test]
async fn relocation_requires_a_bound_peer_even_when_a_nomination_pins_the_zone() {
    let api = affinity_pod("api", "web", LABEL_ZONE, "");
    let first = affinity_pod("web", "web", LABEL_ZONE, "");
    let pending = web_pod("pending");
    let east = launching("pending");
    let mut bound = web_pod("bound");
    bound.spec.as_mut().unwrap().node_name = Some("west".into());
    let residents = [(&pending, Some(east.as_ref())), (&bound, None)];
    let nodes = [worker("east"), worker("west")];
    for (pod, sources, count, expected) in [
        (&api, &[][..], 1, Some("east")),
        (&api, &["source"], 1, None),
        (&first, &["source"], 1, None),
        (&api, &["source"], 2, Some("west")),
    ] {
        let (placed, _) = PlacementBatch {
            hosts: &PodHosts::new(&nodes, &[]),
            reserved: 0,
            ready: &mut slots(1),
            in_flight: &mut HashMap::new(),
            anti_affinity: &AntiAffinity::default(),
        }
        .place_with_topology(
            [(pod, None)].into_iter(),
            residents[..count].iter().copied(),
            &[],
            usize::MAX,
            None,
            sources,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(placed.deferred, usize::from(expected.is_none()));
        assert_eq!(
            placed.ready_nodes.iter().next().map(String::as_str),
            expected
        );
    }
}

#[tokio::test]
async fn cheaper_keeps_hostname_peers_together_on_ready_capacity() {
    let api = affinity_pod("api", "web", LABEL_HOSTNAME, "");
    let web = web_pod("web");
    let mut other = web_pod("other");
    other.labels_mut().clear();
    let pool = ZonePool::new("east", 10, 1);
    // Only the unrelated pod can spill onto a replacement when Web fills the host.
    for (capacity, deferred, replacements) in [(1, 1, 1), (2, 0, 1), (3, 0, 0)] {
        let (placed, plan) = PlacementBatch {
            hosts: &PodHosts::new(&[worker("east")], &[]),
            reserved: 0,
            ready: &mut slots(capacity),
            in_flight: &mut HashMap::new(),
            anti_affinity: &AntiAffinity::default(),
        }
        .place_with_topology(
            [&api, &web, &other].into_iter().map(|p| (p, None)),
            std::iter::empty(),
            &[pool.view()],
            usize::MAX,
            Some(HourlyPrice(20)),
            &["source-a", "source-b"],
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(placed.deferred, deferred);
        assert_eq!(plan.nodes.len(), replacements);
        if let Some(node) = plan.nodes.first() {
            assert_eq!(node.pods, [&other]);
        }
    }
}

#[tokio::test]
async fn cheaper_ranks_ready_capacity_before_launch_options() {
    let mut api = affinity_pod("api", "api", LABEL_ZONE, "");
    api.spec.as_mut().unwrap().containers =
        serde_saphyr::from_str("[{name: api, resources: {requests: {cpu: 100m}}}]").unwrap();
    let web = affinity_pod("web", "web", LABEL_HOSTNAME, "");
    // API has four launch zones, but only east has free CPU. Web fits on either host.
    let pools = ["east", "west", "north", "south"].map(|zone| ZonePool::new(zone, 10, 1));
    let mut ready = slots(1);
    ready
        .get_mut("east")
        .unwrap()
        .insert(RESOURCE_CPU.into(), 100);
    let (placed, plan) = PlacementBatch {
        hosts: &PodHosts::new(&[worker("east"), worker("west")], &[]),
        reserved: 0,
        ready: &mut ready,
        in_flight: &mut HashMap::new(),
        anti_affinity: &AntiAffinity::default(),
    }
    .place_with_topology(
        [&web, &api].into_iter().map(|p| (p, None)),
        std::iter::empty(),
        &pools.each_ref().map(ZonePool::view),
        usize::MAX,
        Some(HourlyPrice(20)),
        &["source"],
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(placed.ready, 2);
    assert!(plan.nodes.is_empty());
}

#[tokio::test]
async fn cheaper_skips_a_split_quote_and_replays_affinity_in_dependency_order() {
    let mut api = affinity_pod("api", "web", LABEL_HOSTNAME, "");
    // Resource packing considers API first, but only Web can start on an empty host.
    api.spec.as_mut().unwrap().containers =
        serde_saphyr::from_str("[{name: api, resources: {requests: {cpu: 100m}}}]").unwrap();
    let web = affinity_pod("web", "web", LABEL_HOSTNAME, "");
    let east = ZonePool::new("east", 10, 1);
    let west = ZonePool::new("west", 10, 1);
    let mut large = ZonePool::new("large", 10, 3);
    large.machine.allocatable.insert(RESOURCE_PODS.into(), 2);
    let pools = [east.view(), west.view(), large.view()];
    let pods = [&api, &web];
    assert!(
        plan_replicas(&pods, &pools, Some(HourlyPrice(3)))
            .await
            .is_none()
    );
    let (placed, plan) = plan_replicas(&pods, &pools, Some(HourlyPrice(4)))
        .await
        .unwrap();
    assert_eq!(placed.deferred, 0);
    assert_eq!(plan.nodes.len(), 1);
    assert_eq!(plan.nodes[0].pods.len(), 2);
}

#[tokio::test]
async fn cheaper_can_switch_hostname_peers_but_cannot_bootstrap_a_cycle() {
    let east = ZonePool::new("east", 10, 1);
    let mut west = ZonePool::new("west", 10, 1);
    west.machine.allocatable.insert(RESOURCE_PODS.into(), 2);
    let pools = [east.view(), west.view()];
    let mut first = web_pod("first");
    first.spec.as_mut().unwrap().node_selector = Some([(LABEL_ZONE.into(), "east".into())].into());
    let mut api = affinity_pod("api", "web", LABEL_HOSTNAME, "");
    api.spec.as_mut().unwrap().node_selector = Some([(LABEL_ZONE.into(), "west".into())].into());
    // Web-1 unlocks the initial proposal. Only Web-2 can satisfy API on the final host.
    let second = web_pod("second");
    let limit = Some(HourlyPrice(3));
    let (placed, plan) = plan_replicas(&[&first, &api, &second], &pools, limit)
        .await
        .unwrap();
    assert_eq!(placed.deferred, 0);
    assert_eq!(plan.nodes.len(), 2);
    for topology in [LABEL_HOSTNAME, LABEL_ZONE] {
        let dependent = affinity_pod("web", "api", topology, "");
        assert!(
            plan_replicas(&[&first, &api, &dependent], &pools, limit)
                .await
                .is_none()
        );
    }
}

#[tokio::test]
async fn affinity_requires_one_peer_to_match_all_selectors_and_namespaces() {
    // East has two partial matches. Only the peer in west matches both terms.
    let [mut old, mut other, mut peer] = ["old", "other", "peer"].map(web_pod);
    old.labels_mut().insert("revision".into(), "v2".into());
    other.labels_mut().insert("app".into(), "other".into());
    old.spec.as_mut().unwrap().node_name = Some("east".into());
    other.spec.as_mut().unwrap().node_name = Some("east".into());
    peer.spec.as_mut().unwrap().node_name = Some("west".into());
    for (namespace, scope, selector, expected) in [
        ("blue", "namespaceSelector: {}", "{}", Some("west")),
        ("blue", "namespaces: [blue, green]", "{}", Some("west")),
        // The full match must belong to both namespace scopes.
        ("green", "namespaces: [blue, green]", "{}", None),
        ("blue", "namespaces: [default]", "{}", None),
        ("green", "namespaces: [green]", "{}", None),
        // Both app values exist in east, but no single pod can have both.
        ("blue", "", "{matchLabels: {app: other}}", None),
    ] {
        peer.metadata.namespace = Some(namespace.into());
        let residents = [(&old, None), (&other, None), (&peer, None)];
        let api = with_affinity(
            "api",
            &format!(
                r#"
- topologyKey: {LABEL_ZONE}
  namespaces: [default, blue]
  labelSelector: {{matchLabels: {{app: web}}}}
- topologyKey: {LABEL_ZONE}
  labelSelector: {selector}
  matchLabelKeys: [revision]
  {scope}
"#
            ),
        );
        let (placed, _) = place_in_zones(&[&api], &mut slots(1), &residents, &[], 0).await;
        assert_eq!(
            placed.ready_nodes.iter().next().map(String::as_str),
            expected
        );
        assert_eq!(placed.deferred, usize::from(expected.is_none()));
    }
}

#[tokio::test]
async fn mixed_affinity_bootstraps_only_when_all_keys_are_empty() {
    // The resident has a zone but no pool label. A new node would have both.
    let pool = ZonePool::new("east", 10, 1);
    let web = mixed_affinity("web", crate::labels::LABEL_NODE_POOL);
    let mut resident = web_pod("resident");
    resident.spec.as_mut().unwrap().node_name = Some("east".into());
    let (placed, plan) = place_in_zones(
        &[&web],
        &mut slots(0),
        &[(&resident, None)],
        &[pool.view()],
        0,
    )
    .await;
    assert_eq!(placed.deferred, 1);
    assert!(plan.nodes.is_empty());
}

#[tokio::test]
async fn deferred_affinity_leaves_other_pods_free_to_share_the_only_node() {
    let mut api = affinity_pod(
        "api",
        "web",
        LABEL_ZONE,
        "namespaceSelector: {matchLabels: {team: blue}}",
    );
    api.spec.as_mut().unwrap().topology_spread_constraints =
        replica("rules").spec.unwrap().topology_spread_constraints;
    let web = web_pod("web");
    let mut worker = web_pod("worker");
    worker.labels_mut().insert("app".into(), "worker".into());
    worker.spec.as_mut().unwrap().node_selector = Some([(LABEL_ZONE.into(), "west".into())].into());

    // The deferred API's spread selector must not pin Web to the cheaper east zone.
    let pool = two_zones(2);
    let pools = [PoolView {
        indices: &[(0, 0), (0, 1)],
        ..pool.view()
    }];
    let (placed, plan) = plan_replicas(&[&api, &web, &worker], &pools, None)
        .await
        .unwrap();
    assert_eq!(placed.deferred, 1);
    assert_eq!(plan.nodes.len(), 1);
    assert_eq!(plan.nodes[0].pods, [&web, &worker]);
}
