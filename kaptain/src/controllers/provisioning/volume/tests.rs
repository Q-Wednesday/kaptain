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

use k8s_openapi::api::core::v1::{Node, Pod};
use kaptain_api::core::v1alpha1::NodePool;
use kube::runtime::reflector;
use tokio::sync::OnceCell;
use tokio::time::Instant;

use super::*;
use crate::controllers::provisioning::capacity::Capacity;
use crate::controllers::provisioning::plan_nodes;
use crate::controllers::provisioning::tests::{in_flight, unschedulable};
use crate::controllers::tests::synced;
use crate::labels::LABEL_ZONE;
use crate::model::instance_type::InstanceType;
use crate::model::resources::RESOURCE_PODS;
use crate::providers::aws::AWSProvider;
use crate::providers::catalog::InstanceCatalog;
use crate::scheduling::{PodHosts, PoolBudget, PoolView};

impl Default for VolumeStores {
    fn default() -> Self {
        Self {
            aliases: &[],
            claims: synced([]),
            volumes: synced([]),
            classes: synced([]),
        }
    }
}

fn pod(name: &str, claims: &[&str]) -> Pod {
    let mut pod = unschedulable(name);
    pod.spec.as_mut().unwrap().volumes = Some(
        claims
            .iter()
            .map(|claim| {
                serde_saphyr::from_str(&format!(
                    "name: {claim}\npersistentVolumeClaim: {{claimName: {claim}}}"
                ))
                .unwrap()
            })
            .collect(),
    );
    pod
}

fn claim(name: &str, spec: &str, phase: &str) -> PersistentVolumeClaim {
    serde_saphyr::from_str(&format!(
        "metadata: {{name: {name}, namespace: default, uid: {name}}}\nspec: {spec}\nstatus: {{phase: {phase}}}"
    ))
    .unwrap()
}

fn storage() -> VolumeStores {
    let disk = |name: &str, key: &str| {
        serde_saphyr::from_str(&format!(
            r#"
metadata:
  name: {name}
spec:
  claimRef:
    namespace: default
    name: {name}
    uid: {name}
  nodeAffinity:
    required:
      nodeSelectorTerms:
      - matchExpressions:
        - {{key: {key}, operator: In, values: [east]}}
      - matchExpressions:
        - {{key: topology.kubernetes.io/zone, operator: In, values: [north]}}
"#
        ))
        .unwrap()
    };
    let class = serde_saphyr::from_str(
        r#"
metadata: {name: delayed}
provisioner: ebs.csi.aws.com
volumeBindingMode: WaitForFirstConsumer
allowedTopologies:
- matchLabelExpressions: [{key: topology.ebs.csi.aws.com/zone, values: [west]}]
"#,
    )
    .unwrap();
    VolumeStores {
        aliases: AWSProvider::VOLUME_TOPOLOGY_ALIASES,
        claims: synced([
            claim("data", "{volumeName: data}", "Bound"),
            claim("generic", "{volumeName: generic}", "Bound"),
            claim("new", "{storageClassName: delayed}", "Pending"),
            claim("waiting", "{storageClassName: immediate}", "Pending"),
        ]),
        volumes: synced([
            disk("data", "topology.ebs.csi.aws.com/zone"),
            disk("generic", LABEL_ZONE),
        ]),
        classes: synced([
            class,
            serde_saphyr::from_str("metadata: {name: immediate}\nprovisioner: ebs.csi.aws.com")
                .unwrap(),
        ]),
    }
}

#[tokio::test]
async fn volume_topology_intersects_pod_and_disk_constraints_before_launch() {
    let bound = pod("db", &["data"]);
    let delayed = pod("batch", &["new"]);
    let conflict = pod("conflict", &["data", "new"]);
    let mut pinned = pod("pinned", &["data"]);
    pinned.spec.as_mut().unwrap().affinity = Some(
        serde_saphyr::from_str(
            r#"
nodeAffinity:
  requiredDuringSchedulingIgnoredDuringExecution:
    nodeSelectorTerms:
    - matchExpressions: [{key: topology.kubernetes.io/zone, operator: In, values: [west]}]
"#,
        )
        .unwrap(),
    );
    let waiting = pod("waiting", &["waiting"]);
    let missing = pod("missing", &["gone"]);
    let workloads = storage()
        .resolve(&[&bound, &delayed, &conflict, &pinned, &waiting, &missing])
        .await;
    let mut capacity = Capacity::default();
    let placement = capacity.place(&workloads, &PodHosts::new(&[], &[])).await;
    assert_eq!(placement.deferred, 2);

    let pool: NodePool = serde_saphyr::from_str(sample!("nodepool.yaml")).unwrap();
    let mut machine = InstanceType::test_machine();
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
    let plan = plan_nodes(placement.unplaced, &pools, &capacity).await;
    assert_eq!((plan.nodes.len(), plan.rejected, plan.deferred), (2, 2, 0));
    for (node, (pod, zone)) in plan
        .nodes
        .iter()
        .zip([(&bound, "east"), (&delayed, "west")])
    {
        assert_eq!(node.pods, [pod]);
        let (spec, _) = node.to_spec(&pools);
        let zones = spec
            .requirements
            .iter()
            .find(|r| r.key == LABEL_ZONE)
            .unwrap();
        assert_eq!(zones.values, [zone]);
    }
}

#[tokio::test]
async fn volume_topology_checks_real_node_labels_and_every_possible_launch_zone() {
    let db = pod("db", &["data"]);
    // Same zone after normalization, but only the first claim requires the CSI label.
    let generic = pod("generic", &["generic"]);
    let workloads = storage().resolve(&[&db, &generic]).await;
    let mut capacity = Capacity::default();
    let mut node = Node::default();
    node.metadata.name = Some("worker-east".into());
    node.labels_mut().insert(LABEL_ZONE.into(), "east".into());
    capacity
        .nodes
        .insert(node.name_any(), [(RESOURCE_PODS.into(), 1)].into());
    let mut instance = in_flight("");
    let name = instance.name_any();
    capacity
        .in_flight
        .insert(name, [(RESOURCE_PODS.into(), 1)].into());
    instance.spec.requirements = serde_saphyr::from_str(
        "[{key: topology.kubernetes.io/zone, operator: In, values: [east, west]}]",
    )
    .unwrap();
    let result = capacity
        .place(
            &workloads,
            &PodHosts::new(&[Arc::new(node)], &[Arc::new(instance)]),
        )
        .await;
    assert_eq!(result.ready, 1);
    assert_eq!(result.unplaced.len(), 1);
    assert_eq!(result.unplaced[0].0, &db);
}

#[tokio::test]
async fn volume_topology_uses_only_the_configured_provider_aliases_in_flight() {
    let db = pod("db", &["data"]);
    let mut instance = in_flight("");
    instance
        .labels_mut()
        .insert(LABEL_ZONE.into(), "east".into());
    let instances = [Arc::new(instance)];
    let mut stores = storage();
    for (aliases, expected) in [(AWSProvider::VOLUME_TOPOLOGY_ALIASES, 1), (&[], 0)] {
        stores.aliases = aliases;
        let workloads = stores.resolve(&[&db]).await;
        let mut capacity = Capacity::default();
        capacity
            .in_flight
            .insert(instances[0].name_any(), [(RESOURCE_PODS.into(), 1)].into());
        let result = capacity
            .place(&workloads, &PodHosts::new(&[], &instances))
            .await;
        assert_eq!(result.in_flight, expected);
    }
}

#[tokio::test(start_paused = true)]
async fn volume_topology_only_defers_pods_missing_usable_bindings() {
    let mut stores = storage();
    let (classes, _writer) = reflector::store();
    stores.classes = SharedStore::track(classes).0;
    stores.claims = synced([
        claim("data", "{volumeName: data}", "Bound"),
        claim("generic", "{volumeName: generic}", "Pending"),
        claim("new", "{storageClassName: delayed}", "Pending"),
    ]);
    let bound = pod("bound", &["data"]);
    let prebound = pod("prebound", &["generic"]);
    let delayed = pod("delayed", &["new"]);
    let plain = unschedulable("plain");
    let mut ephemeral = unschedulable("scratch");
    ephemeral.spec.as_mut().unwrap().volumes = Some(
        serde_saphyr::from_str("[{name: tmp, ephemeral: {volumeClaimTemplate: {spec: {}}}}]")
            .unwrap(),
    );

    let start = Instant::now();
    let workloads = stores
        .resolve(&[&delayed, &plain, &prebound, &bound, &ephemeral])
        .await;
    assert_eq!(Instant::now(), start);
    let placement = Capacity::default()
        .place(&workloads, &PodHosts::new(&[], &[]))
        .await;
    assert_eq!(placement.deferred, 3);
    assert!(
        placement
            .unplaced
            .iter()
            .map(|(pod, _)| *pod)
            .eq([&plain, &bound])
    );
}
