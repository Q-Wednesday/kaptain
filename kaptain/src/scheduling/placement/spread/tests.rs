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

use k8s_openapi::api::core::v1::Node;
use kaptain_api::v1alpha1::NodeInstance;
use kube::ResourceExt;

use super::*;
use crate::labels::LABEL_HOSTNAME;
use crate::model::resources::{Allocatable, RESOURCE_PODS};
use crate::scheduling::AntiAffinity;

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
async fn zone_spread_counts_nominations_and_ignores_other_revisions_and_namespaces() {
    let mut old = replica("old");
    old.labels_mut().insert("revision".into(), "v0".into());
    old.spec.as_mut().unwrap().node_name = Some("west".into());
    let mut foreign = replica("foreign");
    foreign.metadata.namespace = Some("other".into());
    foreign.spec.as_mut().unwrap().node_name = Some("west".into());
    let reserved = replica("nominated");
    let ni: NodeInstance = serde_saphyr::from_str(
        "metadata: {name: pending}\nspec:\n  templateRef: {kind: AWSNodeTemplate, name: default}\n  requirements: [{key: topology.kubernetes.io/zone, operator: In, values: [east]}]",
    ).unwrap();
    let mut job = replica("job");
    rule(&mut job).min_domains = Some(3);
    let mut hostname = replica("host");
    rule(&mut hostname).topology_key = LABEL_HOSTNAME.into();
    let batch = PlacementBatch {
        nodes: &[worker("east"), worker("west")],
        instances: &[Arc::new(ni)],
        ready: &mut slots(4),
        in_flight: &mut HashMap::from([("pending".to_owned(), [(RESOURCE_PODS.into(), 4)].into())]),
        anti_affinity: &AntiAffinity::default(),
    };
    let placement = batch
        .place_with_spread(
            [&job, &hostname].into_iter().map(|p| (p, None)),
            [(&reserved, Some("pending")), (&old, None), (&foreign, None)].into_iter(),
            &[],
            usize::MAX,
        )
        .await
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
        let result = batch
            .place_with_spread(
                [(&job, None)].into_iter(),
                [(&bound, None)].into_iter(),
                &[],
                0,
            )
            .await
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
    let result = PlacementBatch {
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
    )
    .await
    .unwrap();
    assert_eq!((result.ready, result.deferred), (2, 0));
    assert!(result.unplaced.is_empty());
}
