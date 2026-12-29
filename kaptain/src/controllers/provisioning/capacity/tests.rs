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

use k8s_openapi::api::apps::v1::DaemonSet;
use k8s_openapi::api::core::v1::{Node, Pod};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::Time;
use k8s_openapi::jiff::Timestamp;
use kaptain_api::core::v1alpha1::NodePool;
use kube::runtime::reflector;
use kube::runtime::watcher::Event;

use super::super::selection;
use super::super::tests::{in_flight, job, unschedulable, worker};
use super::super::volume::VolumeStores;
use super::*;
use crate::controllers::conditions::{STATUS_TRUE, set_ready};
use crate::controllers::tests::synced;
use crate::labels::LABEL_NODE_POOL;
use crate::model::node::{
    NO_EXECUTE, NO_SCHEDULE, TAINT_NOT_READY, TAINT_UNREGISTERED, disruption_taints,
};
use crate::model::resources::{RESOURCE_CPU, RESOURCE_MEMORY, RESOURCE_PODS};

#[tokio::test]
async fn normalized_capacity_stays_in_flight_until_registration_finishes() {
    let now = Timestamp::UNIX_EPOCH;
    let pools = reflector::store().0;
    let mut ni = in_flight("default/job");
    ni.spec.cpu_normalization_baseline = Some("m5.large".into());
    ni.spec.requests = serde_saphyr::from_str("{cpu: 500m}").unwrap();
    ni.status = Some(
        serde_saphyr::from_str(
            "providerID: test://worker\nallocatable: {cpu: 2316m}\ncpuNormalizationRatio: '1.2'",
        )
        .unwrap(),
    );
    let instances = [Arc::new(ni)];
    let selected = selection::reservations(&instances, &pools, now);
    let capacity = Capacity::snapshot(
        &[worker()],
        &instances,
        &selected,
        &[],
        &mut PodRequests::default(),
    )
    .await;
    assert!(capacity.nodes.is_empty());
    assert_eq!(capacity.in_flight["worker"][RESOURCE_CPU], 1816);
}

#[tokio::test]
async fn initializing_node_stays_in_flight_until_ready_and_registered() {
    let now = Timestamp::UNIX_EPOCH;
    let pools = reflector::store().0;
    let mut ni = in_flight("default/job");
    ni.spec.requests = serde_saphyr::from_str("{cpu: 500m}").unwrap();
    ni.spec.startup_taints =
        serde_saphyr::from_str("[{key: cilium/not-ready, effect: NoSchedule}]").unwrap();
    ni.status = Some(
        serde_saphyr::from_str("providerID: test://worker\nallocatable: {cpu: 1900m}").unwrap(),
    );
    let snapshot = |node: Node, instance: &NodeInstance| {
        let instances = [Arc::new(instance.clone())];
        let pools = &pools;
        async move {
            let selected = selection::reservations(&instances, pools, now);
            Capacity::snapshot(
                &[Arc::new(node)],
                &instances,
                &selected,
                &[],
                &mut PodRequests::default(),
            )
            .await
        }
    };

    let mut not_ready = (*worker()).clone();
    not_ready.status.as_mut().unwrap().conditions =
        Some(serde_saphyr::from_str("[{type: Ready, status: 'False'}]").unwrap());
    let tainted = |key: &str, effect: &str| {
        let mut node = (*worker()).clone();
        node.spec.as_mut().unwrap().taints =
            Some(serde_saphyr::from_str(&format!("[{{key: {key}, effect: {effect}}}]")).unwrap());
        node
    };
    for node in [
        not_ready.clone(),
        tainted(TAINT_UNREGISTERED, NO_EXECUTE),
        tainted(TAINT_NOT_READY, NO_SCHEDULE),
        tainted("cilium/not-ready", NO_SCHEDULE),
    ] {
        let capacity = snapshot(node, &ni).await;
        assert!(capacity.nodes.is_empty());
        assert_eq!(capacity.in_flight["worker"][RESOURCE_CPU], 1400);
    }

    // Missing requested extended resources also keep the instance in_flight.
    let mut gpu_ni = ni.clone();
    gpu_ni.spec.requests = serde_saphyr::from_str("{cpu: 500m, 'nvidia.com/gpu': '1'}").unwrap();
    let gpu_capacity = snapshot((*worker()).clone(), &gpu_ni).await;
    assert!(gpu_capacity.nodes.is_empty());
    assert_eq!(gpu_capacity.in_flight["worker"][RESOURCE_CPU], 1400);

    // Deleting, cordoned, or disrupting nodes must never stay in in_flight capacity.
    let mut deleting = not_ready.clone();
    deleting.metadata.deletion_timestamp = Some(Time(now));
    let mut cordoned = not_ready.clone();
    cordoned.spec.as_mut().unwrap().unschedulable = Some(true);
    let mut disrupted = not_ready.clone();
    disrupted.spec.as_mut().unwrap().taints = Some(disruption_taints(&disrupted, true));
    for node in [deleting, cordoned, disrupted] {
        let capacity = snapshot(node, &ni).await;
        assert!(capacity.nodes.is_empty());
        assert!(capacity.in_flight.is_empty());
    }

    // A previously Ready instance that later turns NotReady must not return to in_flight.
    set_ready(
        &mut ni.status.as_mut().unwrap().conditions,
        STATUS_TRUE,
        String::new(),
        1,
        &Time(now),
    );
    let degraded = snapshot(not_ready, &ni).await;
    assert!(degraded.nodes.is_empty());
    assert!(degraded.in_flight.is_empty());
}

#[tokio::test]
async fn registration_keeps_daemon_reservation_until_binding() {
    let now = Timestamp::UNIX_EPOCH;
    let pools = reflector::store().0;
    let mut instance = in_flight("default/job,default/job");
    instance.metadata.labels = Some([(LABEL_NODE_POOL.into(), "workers".into())].into());
    instance.status = Some(serde_saphyr::from_str(
        "providerID: test://worker\ncapacity: {cpu: '2', memory: 8Gi}\nallocatable: {cpu: 1900m, memory: 7Gi, pods: '10'}"
    ).unwrap());
    instance.spec.requests = serde_saphyr::from_str("{cpu: 600m, memory: 1Gi, pods: '2'}").unwrap();
    let instances = [Arc::new(instance)];
    let pods = [Arc::new(job())];
    let selection = selection::select(&pods, &instances, &pools, vec![], now);
    let mut cache = PodRequests::default();
    let before = Capacity::snapshot(&[], &instances, &selection, &[], &mut cache).await;
    let free = &before.in_flight["worker"];
    assert_eq!(
        (
            free[RESOURCE_CPU],
            free[RESOURCE_MEMORY],
            free[RESOURCE_PODS]
        ),
        (1300, 6 << 30, 8)
    );

    let ds: DaemonSet = serde_saphyr::from_str(
        r#"
metadata: {namespace: system, name: agent}
spec:
  selector: {}
  template:
    spec:
      nodeSelector: {kaptain.sh/nodepool: workers}
      containers: [{name: agent, resources: {requests: {cpu: 100m}}}]
"#,
    )
    .unwrap();
    let mut other = ds.clone();
    other.metadata.name = Some("other".into());
    other
        .spec
        .as_mut()
        .unwrap()
        .template
        .spec
        .as_mut()
        .unwrap()
        .node_name = Some("elsewhere".into());
    let sets = [Arc::new(ds), Arc::new(other)];
    let agent: Pod = serde_saphyr::from_str(r#"
metadata:
  namespace: system
  name: agent-a
  ownerReferences: [{apiVersion: apps/v1, kind: DaemonSet, name: agent, controller: true, uid: ignored}]
spec:
  nodeName: registered
  containers: [{name: agent, resources: {requests: {cpu: 150m}}}]
"#).unwrap();
    let nodes = [worker()];
    let with_agent = [pods[0].clone(), Arc::new(agent)];
    for (snapshot, cpu) in [(pods.as_slice(), 1200), (with_agent.as_slice(), 1150)] {
        let selection = selection::select(snapshot, &instances, &pools, vec![], now);
        let capacity = Capacity::snapshot(&nodes, &instances, &selection, &sets, &mut cache).await;
        assert_eq!(capacity.pools, before.pools);
        assert!(capacity.in_flight.is_empty());
        let free = &capacity.nodes["registered"];
        assert_eq!((free[RESOURCE_CPU], free[RESOURCE_PODS]), (cpu, 8));
    }
}

#[tokio::test]
async fn binding_during_a_batch_charges_the_pod_once_and_refreshes_requests() {
    let now = Timestamp::UNIX_EPOCH;
    let pools = reflector::store().0;
    let (pods, mut writer) = reflector::store();
    let mut job = job();
    writer.apply_watcher_event(&Event::Apply(job.clone()));
    let pending = pods.state();
    let mut failed = job.clone();
    failed.status.as_mut().unwrap().phase = Some("Failed".into());
    let mut instance = in_flight("default/job");
    instance.status.get_or_insert_default().node_name = Some("registered".into());
    let instances = [Arc::new(instance)];
    let nodes = [worker()];
    let mut cache = PodRequests::default();

    job.spec.as_mut().unwrap().node_name = Some("registered".into());
    writer.apply_watcher_event(&Event::Apply(job.clone()));
    let bound = pods.state();
    job.spec.as_mut().unwrap().resources =
        Some(serde_saphyr::from_str("requests: {cpu: 800m}").unwrap());
    writer.apply_watcher_event(&Event::Apply(job.clone()));
    let resized = pods.state();
    job.status.as_mut().unwrap().phase = Some("Succeeded".into());
    writer.apply_watcher_event(&Event::Apply(job));

    for (snapshot, expected) in [
        (pending, (1300, 9)),
        (vec![Arc::new(failed)], (1800, 10)),
        (bound.clone(), (1300, 9)),
        (bound, (1300, 9)),
        (resized, (1000, 9)),
        (pods.state(), (1800, 10)),
    ] {
        let selection = selection::select(&snapshot, &instances, &pools, vec![], now);
        let capacity = Capacity::snapshot(&nodes, &instances, &selection, &[], &mut cache).await;
        let free = &capacity.nodes["registered"];
        assert_eq!((free[RESOURCE_CPU], free[RESOURCE_PODS]), expected);
    }
}

#[tokio::test]
async fn planned_quota_survives_a_restart_until_actual_capacity_is_known() {
    let mut instance = in_flight("default/job");
    instance.metadata.labels = Some([(LABEL_NODE_POOL.into(), "workers".into())].into());
    instance.spec.requirements = serde_saphyr::from_str(
        "[{key: kaptain.sh/instance-memory, operator: Lte, values: ['8192']}]",
    )
    .unwrap();
    let limits = serde_saphyr::from_str("{cpu: '4', memory: 16Gi}").unwrap();
    let mut reservations = ReservationCache::default();
    let mut remaining = async |instance: &NodeInstance| {
        let pools = pool_usage(&[], &[Arc::new(instance.clone())], &mut reservations).await;
        let budget = pools["workers"].remaining(Some(&limits)).unwrap();
        (budget.cores, budget.memory_mib)
    };
    assert_eq!(remaining(&instance).await, (0, 0));
    for (value, expected) in [
        ("invalid", (0, 0)),
        (r#"{"cpu":"0","memory":"4Gi"}"#, (0, 12288)),
        (r#"{"cpu":"2","memory":"-1Mi"}"#, (2, 0)),
        (r#"{"cpu":"2","memory":"7577Mi"}"#, (2, 16384 - 7577)),
    ] {
        instance
            .annotations_mut()
            .insert(PLANNED_CAPACITY.into(), value.into());
        assert_eq!(remaining(&instance).await, expected);
    }
    instance.status.get_or_insert_default().capacity =
        serde_saphyr::from_str("{cpu: '1', memory: 4Gi}").unwrap();
    assert_eq!(remaining(&instance).await, (3, 12288));
}

#[tokio::test]
async fn next_window_counts_new_pool_usage_without_double_charging_registration() {
    let limits = serde_saphyr::from_str("{nodes: 2, cpu: '4'}").unwrap();
    let mut instance = in_flight("default/job");
    instance.metadata.labels = Some([(LABEL_NODE_POOL.into(), "workers".into())].into());
    instance
        .annotations_mut()
        .insert(PLANNED_CAPACITY.into(), r#"{"cpu":"2"}"#.into());
    let mut instances = [Arc::new(instance)];
    let remaining = |usage: &PoolResources| {
        let budget = usage.remaining(Some(&limits)).unwrap();
        (budget.nodes, budget.cores)
    };
    let mut reservations = ReservationCache::default();
    let first = pool_usage(&[], &instances, &mut reservations).await;
    assert_eq!(remaining(&first["workers"]), (1, 2));
    let mut nodes = [worker()];
    Arc::make_mut(&mut nodes[0])
        .status
        .as_mut()
        .unwrap()
        .capacity = Some(serde_saphyr::from_str("{cpu: '1'}").unwrap());
    let next = pool_usage(&nodes, &instances, &mut reservations).await;
    assert_eq!(remaining(&next["workers"]), (0, 1));

    Arc::make_mut(&mut instances[0])
        .status
        .get_or_insert_default()
        .node_name = Some("registered".into());
    let registered = pool_usage(&nodes, &instances, &mut reservations).await;
    assert_eq!(remaining(&registered["workers"]), (1, 3));
}

#[tokio::test]
async fn stopped_and_deleting_instances_hold_quota_until_release() {
    let mut instance = in_flight("");
    instance.metadata.labels = Some([(LABEL_NODE_POOL.into(), "workers".into())].into());
    for (state, counted) in [
        (PowerState::Stopped, true),
        (PowerState::Terminating, true),
        (PowerState::Terminated, false),
    ] {
        instance.status.get_or_insert_default().power_state = Some(state);
        if state == PowerState::Terminating {
            instance.metadata.deletion_timestamp = Some(Time(Timestamp::UNIX_EPOCH));
        }
        let snapshot = Capacity::snapshot(
            &[],
            &[Arc::new(instance.clone())],
            &selection::reservations(&[], &reflector::store().0, Timestamp::UNIX_EPOCH),
            &[],
            &mut PodRequests::default(),
        )
        .await;
        assert_eq!(snapshot.pools.contains_key("workers"), counted);
        assert!(snapshot.in_flight.is_empty());
    }
}

#[tokio::test]
async fn resident_anti_affinity_applies_across_the_domain_even_after_cordon() {
    let mut cordoned = worker();
    let node = Arc::make_mut(&mut cordoned);
    node.metadata.name = Some("cordoned".into());
    node.spec = Some(serde_saphyr::from_str("unschedulable: true").unwrap());
    let nodes = [cordoned, worker()];
    let resident: Pod = serde_saphyr::from_str(
        r#"
metadata: {name: resident, namespace: default}
spec:
  nodeName: cordoned
  containers: []
  affinity:
    podAntiAffinity:
      requiredDuringSchedulingIgnoredDuringExecution:
        - topologyKey: kaptain.sh/nodepool
          namespaces: [default]
          namespaceSelector: {matchLabels: {team: backend}}
          labelSelector: {matchLabels: {app: web}}
"#,
    )
    .unwrap();
    let mut web = unschedulable("web");
    web.metadata.labels = Some([("app".into(), "web".into())].into());
    let mut other = web.clone();
    other.metadata.namespace = Some("other".into());
    let api = unschedulable("api");
    let pods = [Arc::new(resident)];
    let now = Timestamp::UNIX_EPOCH;
    let pools = reflector::store().0;
    let selection = selection::select(&pods, &[], &pools, vec![], now);
    let mut capacity =
        Capacity::snapshot(&nodes, &[], &selection, &[], &mut PodRequests::default()).await;
    let workloads = VolumeStores::default().resolve(&[&web, &other, &api]).await;
    let result = capacity.place(&workloads, &nodes, &[]).await;
    assert_eq!(
        (result.ready, result.deferred, result.unplaced.len()),
        (1, 1, 1)
    );
    assert_eq!(result.unplaced[0].0, &web);
    assert_eq!(capacity.nodes["registered"][RESOURCE_PODS], 9);
}

#[test]
fn node_status_changes_only_invalidate_usage_when_quota_inputs_change() {
    let before = worker();
    let mut after = (*before).clone();
    after.metadata.resource_version = Some("2".into());
    after.status.as_mut().unwrap().conditions = None;
    assert!(same_node_usage(&before, &after));
    after.status.as_mut().unwrap().capacity = Some(serde_saphyr::from_str("{cpu: '2'}").unwrap());
    assert!(!same_node_usage(&before, &after));
}

#[tokio::test]
async fn relocation_requires_ready_instances_even_before_node_name_is_recorded() {
    let nodes = [worker()];
    let mut instance = in_flight("");
    instance.status.get_or_insert_default().provider_id = Some("test://worker".into());
    let now = Timestamp::UNIX_EPOCH;
    let pools = reflector::store().0;
    let instances = [Arc::new(instance)];
    let mut selection = selection::reservations(&instances, &pools, now);
    let mut cache = PodRequests::default();
    let normal = Capacity::snapshot(&nodes, &instances, &selection, &[], &mut cache).await;
    assert!(normal.nodes.contains_key("registered"));
    selection.mode = PlacementMode::Relocate {
        sources: &["other"],
    };
    let moving = Capacity::snapshot(&nodes, &instances, &selection, &[], &mut cache).await;
    assert!(moving.nodes.is_empty());
    assert_eq!(normal.pools, moving.pools);
}

#[tokio::test]
async fn relocation_requires_room_for_every_draining_workload() {
    let mut source = worker();
    let node = Arc::make_mut(&mut source);
    node.metadata.name = Some("source".into());
    node.spec.as_mut().unwrap().provider_id = None;
    let nodes = [source, worker()];
    let mut deleting = in_flight("");
    deleting.metadata.deletion_timestamp = Some(Time(Timestamp::now()));
    deleting.status.get_or_insert_default().node_name = Some("draining".into());
    let instances = [Arc::new(deleting)];
    let now = Timestamp::UNIX_EPOCH;
    let pools = reflector::store().0;
    let mut selection = selection::reservations(&instances, &pools, now);
    selection.mode = PlacementMode::Relocate {
        sources: &["source"],
    };
    let mut capacity = Capacity::snapshot(
        &nodes,
        &instances,
        &selection,
        &[],
        &mut PodRequests::default(),
    )
    .await;
    let mut moving = job();
    moving.spec.as_mut().unwrap().node_name = Some("draining".into());
    let pods = [Arc::new(moving)];
    assert!(!capacity.nodes.contains_key("source"));
    assert!(
        capacity
            .reserve_draining(&nodes, &pods, &VolumeStores::default())
            .await
            .is_some()
    );
    assert_eq!(capacity.nodes["registered"][RESOURCE_CPU], 1300);
    capacity
        .nodes
        .get_mut("registered")
        .unwrap()
        .insert(RESOURCE_CPU.into(), 100);
    assert!(
        capacity
            .reserve_draining(&nodes, &pods, &VolumeStores::default())
            .await
            .is_none()
    );
}

#[tokio::test]
async fn retiring_pool_excludes_untainted_nodes_and_launches_but_keeps_quota() {
    let pool: NodePool = serde_saphyr::from_str(
        "metadata: {name: workers}\nspec: {templateRef: {group: aws.kaptain.sh, kind: AWSNodeTemplate, name: default}, lifecycle: Retiring}",
    )
    .unwrap();
    let pools = synced([pool]);
    let mut launching = in_flight("default/job");
    launching
        .labels_mut()
        .insert(LABEL_NODE_POOL.into(), "workers".into());
    launching.spec.requests = serde_saphyr::from_str("{cpu: 500m}").unwrap();
    launching.status = Some(serde_saphyr::from_str("allocatable: {cpu: 1900m}").unwrap());
    let instances = [Arc::new(launching)];
    let now = Timestamp::UNIX_EPOCH;
    let capacity = Capacity::snapshot(
        &[worker()],
        &instances,
        &selection::reservations(&instances, pools.ready().await.unwrap(), now),
        &[],
        &mut PodRequests::default(),
    )
    .await;
    assert!(capacity.nodes.is_empty());
    assert!(capacity.in_flight.is_empty());
    let one = serde_saphyr::from_str("{nodes: 1}").unwrap();
    let two = serde_saphyr::from_str("{nodes: 2}").unwrap();
    assert!(!capacity.pools["workers"].within(&one).unwrap());
    assert!(capacity.pools["workers"].within(&two).unwrap());
}
