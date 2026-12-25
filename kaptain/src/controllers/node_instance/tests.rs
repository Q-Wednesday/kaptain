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

use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use k8s_openapi::api::core::v1::{Node, Taint};
use k8s_openapi::apimachinery::pkg::api::resource::Quantity;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::Time;
use k8s_openapi::jiff::Timestamp;
use kaptain_api::v1alpha1::node_pool::{Requirement, RequirementOperator};
use kaptain_api::v1alpha1::{NodeInstance, NodePool};
use kube::client::Body;
use kube::core::Status;
use kube::runtime::controller::Action;
use kube::runtime::events::Recorder;
use kube::runtime::finalizer::Error as FinalizerError;
use kube::runtime::reflector;
use kube::runtime::watcher::Event;
use kube::{Api, Client, ResourceExt};
use serde_json::{Value, json};

use super::launch::{can_replay, retry_choice};
use super::metadata::node_update;
use super::registration::{Registration, registration, registration_patch};
use super::termination::{evict_pods, wait_for_volumes};
use super::{ATTEMPT, Cleanup, Error, FINALIZER, LiveList, Registrations, cleanup_target, status};
use crate::controllers::conditions::{
    FAILED, INITIALIZATION_TIMEOUT, INITIALIZED, LAUNCHED, NODE_NOT_READY, READY, REGISTERED,
    REGISTRATION_TIMEOUT, RESOURCE_NOT_REGISTERED, STARTUP_TAINTS_EXIST, STATUS_FALSE, STATUS_TRUE,
    current_condition, has_condition,
};
use crate::controllers::{NODE_POOL_SNAPSHOT, versioned_patch};
use crate::labels::{LABEL_CAPACITY_TYPE, LABEL_INSTANCE_FAMILY, LABEL_REGISTERED, LABEL_ZONE};
use crate::model::instance_type::CapacityType::{OnDemand, Spot};
use crate::providers::aws::AWSProvider;
use crate::providers::instance::LaunchFailure::{Capacity, Throttled, Unknown};
use crate::runtime::{CONFLICT_RETRY_INTERVAL, ErrorPolicy, RETRY_INTERVAL, SharedStore};

#[test]
fn registration_conflicts_retry_quickly_without_hiding_other_errors() {
    let failed = |reason| {
        FinalizerError::ApplyFailed(Error::Kubernetes(kube::Error::Api(
            Status::failure("update failed", reason).into(),
        )))
    };
    let conflict = failed("Conflict");
    assert!(conflict.is_conflict());
    assert_eq!(
        conflict.retry_action(),
        Action::requeue(CONFLICT_RETRY_INTERVAL)
    );
    let forbidden = failed("Forbidden");
    assert!(!forbidden.is_conflict());
    assert_eq!(forbidden.retry_action(), Action::requeue(RETRY_INTERVAL));
}

pub(super) fn worker() -> NodeInstance {
    serde_saphyr::from_str(
        r#"
metadata: {name: worker, uid: worker-uid, generation: 1, resourceVersion: "7"}
spec:
  templateRef: {kind: AWSNodeTemplate, name: default}
  requirements:
    - {key: kaptain.sh/capacity-type, operator: In, values: [spot, on-demand]}
"#,
    )
    .unwrap()
}

fn launched() -> NodeInstance {
    let mut ni = worker();
    let mut status = status::launch_status(&ni, STATUS_TRUE, String::new());
    status.provider_id = Some("aws:///us-east-1a/i-test".into());
    status.conditions[0].last_transition_time = Time(Timestamp::UNIX_EPOCH);
    ni.status = Some(status);
    ni
}

#[test]
fn registration_deadline_survives_reconciliation_and_keeps_ec2_cleanup() {
    let mut ni = launched();
    let before = Time(Timestamp::from_second(899).unwrap());
    let step = registration(&ni, &[], &before, true).unwrap();
    assert!(matches!(step, Registration::Waiting(d) if d == Duration::from_secs(1)));
    ni.status = Some(status::node_status(&ni, &step, &before));

    let deadline = Time(Timestamp::from_second(900).unwrap());
    let step = registration(&ni, &[], &deadline, true).unwrap();
    let updated = status::node_status(&ni, &step, &deadline);
    let condition = current_condition(&updated.conditions, REGISTERED, Some(1)).unwrap();
    assert_eq!(condition.reason, REGISTRATION_TIMEOUT);
    assert_eq!(condition.status, STATUS_FALSE);
    ni.status = Some(updated);
    assert!(
        matches!(cleanup_target::<AWSProvider>(&ni).unwrap(), Cleanup::Instance { id, observed: true } if id == "i-test")
    );
}

fn worker_node() -> Node {
    serde_saphyr::from_str(
        r#"
metadata: {name: worker, resourceVersion: "42"}
spec:
  providerID: aws:///us-east-1a/i-test
  taints:
    - {key: kaptain.sh/unregistered, effect: NoExecute}
    - {key: dedicated, effect: NoSchedule}
status:
  conditions: [{type: Ready, status: "False"}]
  allocatable: {nvidia.com/gpu: "0"}
"#,
    )
    .unwrap()
}

#[test]
fn pool_labels_patch_only_changes_since_the_snapshot() {
    let mut ni = worker();
    let mut snapshot = json!({
        "templateRef": {"kind": "AWSNodeTemplate", "name": "original"},
        "node": {"labels": {"team": "old", "retire": "yes", "stable": "v1", LABEL_ZONE: "az1"},
                 "taints": [{"key": "dedicated", "effect": "NoSchedule"}]}
    });
    ni.annotations_mut()
        .insert(NODE_POOL_SNAPSHOT.into(), snapshot.to_string());
    let pool = NodePool::new(
        "workers",
        serde_json::from_value(json!({
            "templateRef": ni.spec.template_ref,
            "node": {"labels": {"team": "new", "example.com/app": "api", "stable": "v1",
                                LABEL_ZONE: "az2", LABEL_CAPACITY_TYPE: "spot"},
                     "taints": snapshot["node"]["taints"]}
        }))
        .unwrap(),
    );
    let mut node = Node::default();
    node.labels_mut().insert("retire".into(), "yes".into());
    let update = node_update(&ni, &pool, &node).unwrap();
    assert_eq!(
        update.patch,
        json!({"metadata": {"labels": {"team": "new", "retire": null, "example.com/app": "api"}}})
    );
    snapshot["node"]["labels"] = json!({
        "team": "new", "example.com/app": "api", "stable": "v1", LABEL_ZONE: "az1"
    });
    assert_eq!(
        serde_json::from_str::<Value>(&update.snapshot).unwrap(),
        snapshot
    );
    ni.annotations_mut()
        .insert(NODE_POOL_SNAPSHOT.into(), update.snapshot);
    assert!(node_update(&ni, &pool, &node).is_none());
}

#[test]
fn pool_labels_added_after_launch_can_be_removed_again() {
    let mut ni = worker();
    let mut node = Node::default();
    let spec = json!({"templateRef": ni.spec.template_ref});
    let mut pool = NodePool::new("workers", serde_json::from_value(spec.clone()).unwrap());
    pool.spec
        .node
        .get_or_insert_default()
        .labels
        .insert("team".into(), "backend".into());
    assert!(node_update(&ni, &pool, &node).is_none());
    ni.annotations_mut()
        .insert(NODE_POOL_SNAPSHOT.into(), spec.to_string());
    let added = node_update(&ni, &pool, &node).unwrap();
    assert_eq!(
        added.patch["metadata"]["labels"],
        json!({"team": "backend"})
    );
    ni.annotations_mut()
        .insert(NODE_POOL_SNAPSHOT.into(), added.snapshot);
    pool.spec.node = None;
    node.labels_mut().insert("team".into(), "backend".into());
    let removed = node_update(&ni, &pool, &node).unwrap();
    assert_eq!(removed.patch["metadata"]["labels"], json!({"team": null}));
    ni.annotations_mut()
        .insert(NODE_POOL_SNAPSHOT.into(), removed.snapshot);
    assert!(node_update(&ni, &pool, &node).is_none());
}

fn taint_change(previous: Value, desired: Value) -> (NodeInstance, NodePool, Node) {
    let mut ni = worker();
    let live = serde_json::from_value(json!({"spec": {"taints": previous["taints"]}})).unwrap();
    let snapshot = json!({"templateRef": ni.spec.template_ref, "node": previous});
    ni.annotations_mut()
        .insert(NODE_POOL_SNAPSHOT.into(), snapshot.to_string());
    let spec = json!({"templateRef": ni.spec.template_ref, "node": desired});
    let pool = NodePool::new("workers", serde_json::from_value(spec).unwrap());
    (ni, pool, live)
}

fn assert_taints(actual: &Value, expected: &[&Value]) {
    let taints = actual.as_array().unwrap();
    assert_eq!(taints.len(), expected.len());
    for taint in expected {
        assert!(taints.contains(taint), "missing {taint} in {actual}");
    }
}

#[test]
fn pool_taints_merge_with_live_taints_and_labels_in_one_patch() {
    let old = json!({"key": "team", "value": "old", "effect": "NoSchedule"});
    let retired = json!({"key": "retired", "effect": "PreferNoSchedule"});
    let extra = json!({"key": "team", "value": "external", "effect": "PreferNoSchedule"});
    let added = json!({"key": "gpu", "effect": "PreferNoSchedule"});
    let updated = json!({"key": "team", "value": "new", "effect": "NoSchedule"});
    let evict = json!({"key": "team", "effect": "NoExecute"});
    let (mut ni, mut pool, mut live) = taint_change(
        json!({"taints": [old, retired]}),
        json!({"labels": {"team": "new"}, "taints": [updated, added, evict]}),
    );
    live.spec
        .as_mut()
        .unwrap()
        .taints
        .as_mut()
        .unwrap()
        .push(serde_json::from_value(extra.clone()).unwrap());
    let update = node_update(&ni, &pool, &live).unwrap();
    assert_eq!(update.patch["metadata"]["labels"], json!({"team": "new"}));
    assert_taints(
        &update.patch["spec"]["taints"],
        &[&extra, &updated, &added, &evict],
    );
    let saved: Value = serde_json::from_str(&update.snapshot).unwrap();
    assert_taints(&saved["node"]["taints"], &[&updated, &added, &evict]);
    ni.annotations_mut()
        .insert(NODE_POOL_SNAPSHOT.into(), update.snapshot);
    pool.spec.node.as_mut().unwrap().taints.reverse();
    assert!(node_update(&ni, &pool, &live).is_none());
}

#[test]
fn pool_taints_switch_between_no_schedule_and_no_execute() {
    let reserved = json!({"key": "kaptain.sh/disrupting", "effect": "NoSchedule"});
    let previous = json!([
        {"key": "dedicated", "effect": "NoSchedule"},
        {"key": "evict", "effect": "NoExecute"},
        reserved
    ]);
    let startup = json!([{"key": "init", "effect": "NoSchedule"}]);
    let dedicated = json!({"key": "dedicated", "effect": "NoExecute"});
    let evict = json!({"key": "evict", "effect": "NoSchedule"});
    let (mut ni, pool, live) = taint_change(
        json!({"taints": previous, "startupTaints": startup}),
        json!({
            "taints": [dedicated, evict],
            "startupTaints": [{"key": "other", "effect": "NoSchedule"}]
        }),
    );
    let update = node_update(&ni, &pool, &live).unwrap();
    let expected = [&dedicated, &reserved, &evict];
    assert_taints(&update.patch["spec"]["taints"], &expected);
    let saved: Value = serde_json::from_str(&update.snapshot).unwrap();
    assert_taints(&saved["node"]["taints"], &expected);
    assert_eq!(saved["node"]["startupTaints"], startup);
    ni.annotations_mut()
        .insert(NODE_POOL_SNAPSHOT.into(), update.snapshot);
    assert!(node_update(&ni, &pool, &live).is_none());
}

#[test]
fn pool_taints_update_and_remove_no_execute() {
    let old = json!({"key": "team", "value": "old", "effect": "NoExecute"});
    let updated = json!({"key": "team", "value": "new", "effect": "NoExecute"});
    let (mut ni, mut pool, live) =
        taint_change(json!({"taints": [old]}), json!({"taints": [updated]}));
    let update = node_update(&ni, &pool, &live).unwrap();
    assert_eq!(update.patch["spec"]["taints"], json!([updated]));
    let saved: Value = serde_json::from_str(&update.snapshot).unwrap();
    assert_eq!(saved["node"]["taints"], json!([updated]));

    let live: Node = serde_json::from_value(update.patch.clone()).unwrap();
    ni.annotations_mut()
        .insert(NODE_POOL_SNAPSHOT.into(), update.snapshot);
    assert!(node_update(&ni, &pool, &live).is_none());
    pool.spec.node = None;
    let removed = node_update(&ni, &pool, &live).unwrap();
    assert_eq!(removed.patch["spec"]["taints"], json!([]));
}

#[test]
fn replacement_waits_for_uncordon_and_taint_removal() {
    use crate::model::node::{NO_SCHEDULE, TAINT_UNSCHEDULABLE};

    let ni = launched();
    let mut node = worker_node();
    node.status.as_mut().unwrap().conditions.as_mut().unwrap()[0].status = STATUS_TRUE.into();
    let now = Time(Timestamp::from_second(1).unwrap());
    let initialized = |node: &Node| {
        let nodes = [Arc::new(node.clone())];
        matches!(
            registration(&ni, &nodes, &now, true),
            Some(Registration::Matched { blocker: None, .. })
        )
    };
    node.spec.as_mut().unwrap().unschedulable = Some(true);
    assert!(!initialized(&node));
    let spec = node.spec.as_mut().unwrap();
    spec.unschedulable = None;
    spec.taints = Some(vec![Taint {
        key: TAINT_UNSCHEDULABLE.into(),
        effect: NO_SCHEDULE.into(),
        ..Default::default()
    }]);
    assert!(!initialized(&node));
    node.spec.as_mut().unwrap().taints = None;
    assert!(initialized(&node));
}

#[test]
fn registered_node_can_finish_initializing_after_the_deadline() {
    let mut ni = launched();
    ni.spec.startup_taints = serde_saphyr::from_str("[{key: init, effect: NoSchedule}]").unwrap();
    ni.spec
        .requests
        .insert("nvidia.com/gpu".into(), Quantity("1".into()));
    let mut node = worker_node();
    node.spec.as_mut().unwrap().taints = Some(ni.spec.startup_taints.clone());
    let mut check = |node: &Node, second, reason| {
        let now = Time(Timestamp::from_second(second).unwrap());
        let nodes = [Arc::new(node.clone())];
        let step = registration(&ni, &nodes, &now, true).unwrap();
        let updated = status::node_status(&ni, &step, &now);
        let initialized = current_condition(&updated.conditions, INITIALIZED, Some(1)).unwrap();
        assert_eq!(initialized.reason, reason);
        if reason == INITIALIZATION_TIMEOUT {
            assert_eq!(initialized.status, STATUS_FALSE);
            assert_eq!(
                current_condition(&updated.conditions, READY, Some(1))
                    .unwrap()
                    .status,
                STATUS_FALSE
            );
        }
        ni.status = Some(updated);
        assert!(has_condition(&ni, REGISTERED));
        assert_eq!(has_condition(&ni, READY), reason == INITIALIZED);
        assert!(!matches!(
            registration(&ni, &[], &now, true),
            Some(Registration::TimedOut)
        ));
    };
    check(&node, 901, NODE_NOT_READY);
    node.status.as_mut().unwrap().conditions.as_mut().unwrap()[0].status = STATUS_TRUE.into();
    check(&node, 902, STARTUP_TAINTS_EXIST);
    node.spec.as_mut().unwrap().taints = None;
    check(&node, 2700, RESOURCE_NOT_REGISTERED);
    check(&node, 2701, INITIALIZATION_TIMEOUT);
    node.status.as_mut().unwrap().allocatable =
        Some(serde_saphyr::from_str("{nvidia.com/gpu: '1'}").unwrap());
    check(&node, 2702, INITIALIZED);
    assert_eq!(ni.status.unwrap().node_name.as_deref(), Some("worker"));
}

#[test]
fn registration_requires_one_node_and_removes_only_the_bootstrap_taint() {
    let ni = launched();
    let mut node = worker_node();
    node.finalizers_mut().push("other".into());
    let labels = [(LABEL_INSTANCE_FAMILY.into(), "g5".into())].into();
    let changes = registration_patch(&ni, &node, labels, false, true).unwrap();
    let patch = versioned_patch(&node, changes).unwrap();
    assert_eq!(patch["metadata"]["resourceVersion"], "42");
    assert_eq!(patch["metadata"]["finalizers"], json!(["other", FINALIZER]));
    assert_eq!(patch["metadata"]["labels"][LABEL_REGISTERED], "true");
    assert_eq!(patch["metadata"]["labels"][LABEL_INSTANCE_FAMILY], "g5");
    assert_eq!(
        patch["spec"]["taints"],
        json!([{"key":"dedicated", "effect":"NoSchedule"}])
    );
    assert!(patch["metadata"].get("annotations").is_none());
    let mut other = node.clone();
    other.metadata.name = Some("other".into());
    let duplicates = [Arc::new(node), Arc::new(other)];
    let now = Time(Timestamp::from_second(901).unwrap());
    assert!(matches!(
        registration(&ni, &duplicates, &now, true),
        Some(Registration::Multiple)
    ));
}

#[test]
fn normalized_registration_waits_for_the_ratio_allocatable_and_agent() {
    use crate::model::node::{CPU_NORMALIZATION_RATIO, cpu_normalization_ready};
    let mut ni = launched();
    ni.spec.cpu_normalization_baseline = Some("m5.large".into());
    ni.spec
        .requests
        .insert("cpu".into(), Quantity("2200m".into()));
    let status = ni.status.as_mut().unwrap();
    status.cpu_normalization_ratio = Some("1.2".into());
    status
        .allocatable
        .insert("cpu".into(), Quantity("2316m".into()));
    let mut node = worker_node();
    node.status.as_mut().unwrap().conditions.as_mut().unwrap()[0].status = STATUS_TRUE.into();
    let first = registration_patch(&ni, &node, Default::default(), false, false).unwrap();
    assert_eq!(
        first["metadata"]["annotations"],
        json!({CPU_NORMALIZATION_RATIO: "1.2"})
    );
    assert!(first.get("spec").is_none());
    let now = Time(Timestamp::UNIX_EPOCH);
    for (ratio, cpu, agent, ready) in [
        ("1", "2316m", true, false),
        ("1.2", "1930m", true, false),
        ("1.2", "2316m", false, false),
        ("1.2", "2.316", true, true),
        // The actual kubelet reserve can differ from the EKS estimate.
        ("1.2", "2250m", true, true),
        ("1.2", "2400m", true, true),
    ] {
        node.annotations_mut()
            .insert(CPU_NORMALIZATION_RATIO.into(), ratio.into());
        node.status.as_mut().unwrap().allocatable =
            Some([("cpu".into(), Quantity(cpu.into()))].into());
        let confirmed = cpu_normalization_ready(&ni, &node) && agent;
        let nodes = [Arc::new(node.clone())];
        let step = registration(&ni, &nodes, &now, confirmed).unwrap();
        let updated = status::node_status(&ni, &step, &now);
        let initialized = current_condition(&updated.conditions, READY, Some(1))
            .unwrap()
            .status
            == STATUS_TRUE;
        assert_eq!(initialized, ready);
        let patch =
            registration_patch(&ni, &node, Default::default(), initialized, confirmed).unwrap();
        assert_eq!(patch.get("spec").is_some(), ready);
    }
}

#[tokio::test]
async fn only_a_ready_pod_of_the_current_agent_daemonset_on_this_node_counts() {
    use crate::controllers::tests::synced;
    use k8s_openapi::api::{apps::v1::DaemonSet, core::v1::Pod};
    use kube::runtime::reflector::ObjectRef;

    let ds: DaemonSet = serde_json::from_value(json!({"metadata":{
        "name":"kaptain-cpu-agent","namespace":"system","uid":"current"
    }}))
    .unwrap();
    let key = ObjectRef::from_obj(&ds);
    let sets = synced([ds]);
    let node = worker_node();
    for (uid, host, state, expected) in [
        ("current", "other", "True", false),
        ("stale", "worker", "True", false),
        ("current", "worker", "False", false),
        ("current", "worker", "True", true),
    ] {
        let pod: Pod = serde_json::from_value(json!({
          "metadata":{"namespace":"system","name":"agent","ownerReferences":[{
            "apiVersion":"apps/v1","kind":"DaemonSet","name":"kaptain-cpu-agent","uid":uid,"controller":true
          }]},
          "spec":{"nodeName":host,"containers":[{"name":"agent"}]},
          "status":{"phase":"Running","conditions":[{"type":"Ready","status":state}]}
        })).unwrap();
        assert_eq!(
            super::registration::agent_ready(&synced([pod]), &sets, &key, &node).await,
            expected
        );
    }
}

#[test]
fn ready_node_deletion_still_enqueues_its_instance() {
    let (nodes, _writer) = reflector::store();
    let registrations = Registrations::new(SharedStore::track(nodes).0);
    let (store, mut writer) = reflector::store();
    let mut ni = launched();
    let mut node = worker_node();
    node.finalizers_mut().push(FINALIZER.into());
    let now = Time(Timestamp::from_second(1).unwrap());
    let step = Registration::Matched {
        node: &node,
        blocker: None,
    };
    ni.status = Some(status::node_status(&ni, &step, &now));
    registrations.track("aws:///us-east-1a/i-test", &ni);
    writer.apply_watcher_event(&Event::Apply(ni));
    assert!(registrations.for_node(&store, &node).is_empty());
    node.metadata.deletion_timestamp = Some(now);
    assert_eq!(registrations.for_node(&store, &node)[0].name, "worker");
}

async fn json_response(value: Value) -> Result<http::Response<Body>, Infallible> {
    Ok(http::Response::new(Body::from(
        value.to_string().into_bytes(),
    )))
}

#[tokio::test]
async fn missing_node_waits_for_its_last_attachment_even_if_the_name_is_reused() {
    let (store, mut writer) = reflector::store();
    writer.apply_watcher_event(&Event::InitDone);
    let registrations = Registrations::new(SharedStore::track(store).0);
    let mut attachment = Some(json!({"spec": {
        "nodeName": "worker", "attacher": "csi", "source": {"persistentVolumeName": "pv"}
    }}));
    let service = tower::service_fn(move |request: http::Request<Body>| {
        let list = match request.uri().path() {
            "/api/v1/nodes" => json!({"items": [{
                "metadata": {"name": "worker"}, "spec": {"providerID": "other"}
            }]}),
            "/apis/storage.k8s.io/v1/volumeattachments" => {
                json!({"items": attachment.take().as_slice()})
            }
            path => panic!("unexpected request to {path}"),
        };
        json_response(list)
    });
    let client = Client::new(service, "default");
    let nodes = Api::all(client.clone());
    let node = registrations
        .resolve_node(&nodes, "aws:///us-east-1a/i-test")
        .await
        .unwrap();
    assert!(node.is_none());
    let api = Api::all(client);
    let attachments = LiveList::default();
    let check = || wait_for_volumes(&api, &attachments, node.as_ref(), Some("worker"));
    assert!(matches!(check().await, Err(Error::Draining)));
    check().await.unwrap();
}

#[tokio::test]
async fn drain_ignores_daemonsets_and_evicts_workloads_with_empty_dir() {
    let owner = json!([{"apiVersion":"apps/v1","kind":"DaemonSet","controller":true,"name":"agent","uid":"agent"}]);
    let mut pods = vec![
        json!({"metadata":{"name":"csi","namespace":"ns","ownerReferences":owner}}),
        json!({"metadata":{"name":"agent","namespace":"ns","ownerReferences":owner},
            "spec":{"containers":[],"volumes":[{"name":"data","persistentVolumeClaim":{"claimName":"data"}}]}}),
        json!({"metadata":{"name":"app","namespace":"ns"},
            "spec":{"containers":[],"volumes":[{"name":"cache","emptyDir":{}}]}}),
    ];
    let service = tower::service_fn(move |request: http::Request<Body>| {
        let response = match request.uri().path() {
            "/api/v1/pods" => json!({"items": pods}),
            "/api/v1/namespaces/ns/pods/app/eviction" => {
                assert_eq!(request.method(), http::Method::POST);
                pods.retain(|pod| pod["metadata"]["name"] != "app");
                json!({"status":"Success"})
            }
            path => panic!("unexpected request to {path}"),
        };
        json_response(response)
    });
    let pods = Api::all(Client::new(service, "default"));
    assert!(matches!(
        evict_pods(&pods, "worker").await,
        Err(Error::Draining)
    ));
    evict_pods(&pods, "worker").await.unwrap();
}

#[tokio::test]
async fn node_index_tracks_updates_duplicates_and_relists() {
    let (store, mut writer) = reflector::store();
    let (store, mut observe) = SharedStore::track(store);
    let mut apply = |event| {
        writer.apply_watcher_event(&event);
        observe(&Ok(event));
    };
    let registrations = Registrations::new(store);
    let id = "aws:///us-east-1a/i-test";
    let mut node = worker_node();
    apply(Event::Init);
    apply(Event::InitApply(node.clone()));
    apply(Event::InitDone);
    assert_eq!(registrations.matching(id).await.unwrap().len(), 1);
    apply(Event::Apply(node.clone()));
    node.metadata.name = Some("other".into());
    apply(Event::Apply(node.clone()));
    assert_eq!(registrations.matching(id).await.unwrap().len(), 2);
    apply(Event::Delete(node));
    assert_eq!(registrations.matching(id).await.unwrap().len(), 1);
    apply(Event::Init);
    assert!(registrations.matching(id).await.is_err());
    apply(Event::InitDone);
    assert!(registrations.matching(id).await.unwrap().is_empty());
}

#[tokio::test]
async fn concurrent_timeouts_share_only_a_fresh_node_list() {
    let (store, mut writer) = reflector::store();
    writer.apply_watcher_event(&Event::InitDone);
    let (store, _observe) = SharedStore::track(store);
    let registrations = Registrations::new(store);
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let service = tower::service_fn(move |_: http::Request<Body>| {
        count.fetch_add(1, Ordering::Relaxed);
        json_response(json!({"items":[worker_node()]}))
    });
    let api = Api::all(Client::new(service, "default"));
    let (present, absent) = tokio::join!(
        registrations.confirmed_missing(&api, "aws:///us-east-1a/i-test"),
        registrations.confirmed_missing(&api, "other"),
    );
    assert!(!present.unwrap());
    assert!(absent.unwrap());
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert!(
        registrations
            .confirmed_missing(&api, "later")
            .await
            .unwrap()
    );
    assert_eq!(calls.load(Ordering::Relaxed), 2);
}

#[test]
fn only_confirmed_shortages_relax_preferences_or_switch_capacity() {
    let mut ni = worker();
    let preference = |key: &str, value: &str| Requirement {
        key: key.into(),
        operator: RequirementOperator::In,
        values: vec![value.into()],
    };
    let spot = preference(LABEL_CAPACITY_TYPE, Spot.as_str());
    let on_demand = preference(LABEL_CAPACITY_TYPE, OnDemand.as_str());
    let zone = preference(LABEL_ZONE, "us-east-1a");
    for (reason, current, preferences, expected) in [
        (Unknown, Spot, vec![], None),
        (Throttled, Spot, vec![zone.clone()], Some((Spot, true))),
        (Capacity, Spot, vec![], Some((OnDemand, false))),
        (Capacity, Spot, vec![spot.clone()], Some((OnDemand, false))),
        (Capacity, OnDemand, vec![on_demand], Some((Spot, false))),
        (Capacity, Spot, vec![zone.clone()], Some((Spot, false))),
        (
            Capacity,
            Spot,
            vec![spot.clone(), zone],
            Some((Spot, false)),
        ),
    ] {
        ni.spec.preferred_requirements = preferences;
        let choice = retry_choice(&ni, current, reason);
        assert_eq!(
            choice.map(|c| (c.capacity, c.preferred)),
            expected,
            "{reason:?} on {current:?} with {:?}",
            ni.spec.preferred_requirements
        );
    }

    ni.spec.requirements = vec![spot];
    ni.spec.preferred_requirements.clear();
    assert!(retry_choice(&ni, Spot, Capacity).is_none());
}

#[test]
fn a_lost_response_allows_only_one_bounded_replay() {
    assert!(!can_replay(0, 1, false));
    assert!(can_replay(0, 60, false));
    assert!(!can_replay(0, 60, true));
    assert!(!can_replay(0, 300, false));
}

#[tokio::test]
async fn released_launch_reports_failure_and_deletes_only_the_failed_instance() {
    let mut ni = worker();
    ni.annotations_mut().insert(
        ATTEMPT.into(),
        r#"{"state":"created","id":"i-test"}"#.into(),
    );
    assert!(matches!(
        cleanup_target::<AWSProvider>(&ni).unwrap(),
        Cleanup::Instance {
            observed: false,
            ..
        }
    ));
    ni.status = Some(status::launch_status(
        &ni,
        STATUS_FALSE,
        "terminated".into(),
    ));
    assert!(has_condition(&ni, FAILED));
    assert!(matches!(
        cleanup_target::<AWSProvider>(&ni).unwrap(),
        Cleanup::Released
    ));

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let service = tower::service_fn(move |request: http::Request<Body>| {
        let tx = tx.clone();
        async move {
            let (parts, body) = request.into_parts();
            let body = body.collect_bytes().await.unwrap();
            tx.send(serde_json::from_slice::<Value>(&body).unwrap())
                .unwrap();
            let response = if parts.method == http::Method::DELETE {
                Body::from(r#"{"kind":"Status","status":"Success"}"#.as_bytes().to_vec())
            } else {
                Body::from(body)
            };
            Ok::<_, Infallible>(http::Response::new(response))
        }
    });
    let client = Client::new(service, "default");
    let events = Recorder::new(client.clone(), FINALIZER.into());
    status::delete_failed(&Api::all(client), &events, &ni, LAUNCHED)
        .await
        .unwrap();
    let event = rx.try_recv().unwrap();
    assert_eq!(event["note"], "terminated");
    assert_eq!(event["regarding"]["uid"], "worker-uid");
    assert_eq!(
        rx.try_recv().unwrap()["preconditions"],
        json!({"uid":"worker-uid","resourceVersion":"7"})
    );
}
