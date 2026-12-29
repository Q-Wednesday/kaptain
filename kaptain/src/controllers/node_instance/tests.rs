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

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use k8s_openapi::api::core::v1::{Node, Taint};
use k8s_openapi::api::networking::v1::ServiceCIDR;
use k8s_openapi::apimachinery::pkg::api::resource::Quantity;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::Time;
use k8s_openapi::jiff::Timestamp;
use kaptain_api::core::v1alpha1::node_instance::PowerState;
use kaptain_api::core::v1alpha1::node_pool::{Requirement, RequirementOperator};
use kaptain_api::core::v1alpha1::{NodeInstance, NodePool};
use kube::client::Body;
use kube::core::Status;
use kube::runtime::controller::Action;
use kube::runtime::events::Recorder;
use kube::runtime::finalizer::Error as FinalizerError;
use kube::runtime::reflector;
use kube::runtime::watcher::Event;
use kube::{Api, Client, ResourceExt};
use serde_json::{Value, json};

use super::launch::retry_choice;
use super::metadata::node_update;
use super::registration::{Registration, registration, registration_update};
use super::termination::{evict_pods, wait_for_volumes};
use super::{Controller, Error, FINALIZER, LiveList, Registrations, status};
use crate::controllers::NODE_POOL_SNAPSHOT;
use crate::controllers::conditions::{
    FAILED, INITIALIZATION_TIMEOUT, INITIALIZED, LAUNCHED, NODE_NOT_READY, READY, REGISTERED,
    REGISTRATION_TIMEOUT, RELEASED, RESOURCE_NOT_REGISTERED, STARTUP_TAINTS_EXIST, STATUS_FALSE,
    STATUS_TRUE, current_condition, has_condition,
};
use crate::controllers::tests::synced;
use crate::labels::{LABEL_CAPACITY_TYPE, LABEL_REGISTERED, LABEL_ZONE};
use crate::model::instance_type::CapacityType::{OnDemand, Spot};
use crate::model::instance_type::{self, CapacityType, InstanceResources};
use crate::providers::instance::LaunchFailure::{Capacity, Rejected, Retry, Unknown};
use crate::providers::instance::{CloudInstance, InstanceProvider, LaunchFailure, Termination};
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
  templateRef: {group: aws.kaptain.sh, kind: AWSNodeTemplate, name: default}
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
fn partial_launch_observations_preserve_confirmed_annotations() {
    let mut ni = worker();
    ni.annotations_mut()
        .insert("example.com/groups".into(), "a,b".into());
    let mut instance = CloudInstance {
        id: "example".into(),
        instance_type: None,
        zone: None,
        image_id: None,
        annotations: [("example.com/subnet".into(), "subnet-a".into())].into(),
        capacity_type: Spot,
        power_state: PowerState::Starting,
    };
    status::apply_instance_metadata(&mut ni, &mut instance);
    assert_eq!(ni.annotations()["example.com/groups"], "a,b");
    assert_eq!(ni.annotations()["example.com/subnet"], "subnet-a");
}

#[test]
fn registration_deadline_survives_reconciliation_and_keeps_ec2_cleanup() {
    let mut ni = launched();
    let before = Time(Timestamp::from_second(899).unwrap());
    let step = registration(&ni, &[], &before).unwrap();
    assert!(matches!(step, Registration::Waiting(d) if d == Duration::from_secs(1)));
    ni.status = Some(status::node_status(&ni, &step, &before));

    let deadline = Time(Timestamp::from_second(900).unwrap());
    let step = registration(&ni, &[], &deadline).unwrap();
    let updated = status::node_status(&ni, &step, &deadline);
    let condition = current_condition(&updated.conditions, REGISTERED, Some(1)).unwrap();
    assert_eq!(condition.reason, REGISTRATION_TIMEOUT);
    assert_eq!(condition.status, STATUS_FALSE);
    ni.status = Some(updated);
    assert!(!has_condition(&ni, RELEASED));
    assert_eq!(
        ni.status.unwrap().provider_id.as_deref(),
        Some("aws:///us-east-1a/i-test")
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
fn pool_labels_apply_only_changes_since_the_snapshot() {
    let mut ni = worker();
    let mut snapshot = json!({
        "templateRef": {"group": "aws.kaptain.sh", "kind": "AWSNodeTemplate", "name": "original"},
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
                                LABEL_ZONE: "az2", LABEL_CAPACITY_TYPE: "spot",
                                "example.kaptain.sh/instance-family": "compute"},
                     "taints": snapshot["node"]["taints"]}
        }))
        .unwrap(),
    );
    let mut node = Node::default();
    node.labels_mut().insert("retire".into(), "yes".into());
    node.labels_mut().insert("external".into(), "keep".into());
    let update = node_update(&ni, &pool, &node).unwrap();
    let updated = update.node.unwrap();
    assert_eq!(
        json!(updated.labels()),
        json!({"team": "new", "example.com/app": "api", "external": "keep"})
    );
    // A retry after the Node write only needs to save the snapshot.
    assert!(node_update(&ni, &pool, &updated).unwrap().node.is_none());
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
    let node = Node::default();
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
    let node = added.node.unwrap();
    assert_eq!(node.labels()["team"], "backend");
    ni.annotations_mut()
        .insert(NODE_POOL_SNAPSHOT.into(), added.snapshot);
    pool.spec.node = None;
    let removed = node_update(&ni, &pool, &node).unwrap();
    assert!(!removed.node.unwrap().labels().contains_key("team"));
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
fn pool_taints_merge_with_live_taints_and_labels_in_one_update() {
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
    let updated_node = update.node.unwrap();
    assert_eq!(updated_node.labels()["team"], "new");
    assert_taints(
        &json!(updated_node.spec.unwrap().taints),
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
    assert_taints(&json!(update.node.unwrap().spec.unwrap().taints), &expected);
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
    let live = update.node.unwrap();
    assert_eq!(json!(live.spec.as_ref().unwrap().taints), json!([updated]));
    let saved: Value = serde_json::from_str(&update.snapshot).unwrap();
    assert_eq!(saved["node"]["taints"], json!([updated]));

    ni.annotations_mut()
        .insert(NODE_POOL_SNAPSHOT.into(), update.snapshot);
    assert!(node_update(&ni, &pool, &live).is_none());
    pool.spec.node = None;
    let removed = node_update(&ni, &pool, &live).unwrap();
    assert_eq!(removed.node.unwrap().spec.unwrap().taints, Some(vec![]));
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
            registration(&ni, &nodes, &now),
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
        let step = registration(&ni, &nodes, &now).unwrap();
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
            registration(&ni, &[], &now),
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
    let family = "example.kaptain.sh/instance-family";
    let labels = [(family.into(), "compute".into())].into();
    let updated = registration_update(&ni, &node, labels, false).unwrap();
    assert_eq!(updated.resource_version(), node.resource_version());
    assert_eq!(updated.finalizers(), ["other", FINALIZER]);
    assert_eq!(updated.labels()[LABEL_REGISTERED], "true");
    assert_eq!(updated.labels()[family], "compute");
    let taints = updated.spec.as_ref().unwrap().taints.as_ref().unwrap();
    assert_eq!(taints.len(), 1);
    assert_eq!(taints[0].key, "dedicated");
    assert!(updated.annotations().is_empty());
    assert!(registration_update(&ni, &updated, Default::default(), false).is_none());
    let mut other = node.clone();
    other.metadata.name = Some("other".into());
    let duplicates = [Arc::new(node), Arc::new(other)];
    let now = Time(Timestamp::from_second(901).unwrap());
    assert!(matches!(
        registration(&ni, &duplicates, &now),
        Some(Registration::Multiple)
    ));
}

#[test]
fn publishing_the_cpu_ratio_keeps_the_bootstrap_taint() {
    use crate::model::node::CPU_NORMALIZATION_RATIO;
    let mut ni = launched();
    ni.spec.cpu_normalization_baseline = Some("m5.large".into());
    ni.status.as_mut().unwrap().cpu_normalization_ratio = Some("1.2".into());
    let mut node = worker_node();
    node.status.as_mut().unwrap().conditions.as_mut().unwrap()[0].status = STATUS_TRUE.into();
    let updated = registration_update(&ni, &node, Default::default(), false).unwrap();
    assert_eq!(updated.annotations()[CPU_NORMALIZATION_RATIO], "1.2");
    assert_eq!(updated.spec, node.spec);
    let nodes = [Arc::new(updated)];
    let step = registration(&ni, &nodes, &Time(Timestamp::UNIX_EPOCH)).unwrap();
    assert!(matches!(
        step,
        Registration::Matched {
            blocker: Some((STARTUP_TAINTS_EXIST, _)),
            ..
        }
    ));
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
        (Rejected, Spot, vec![], None),
        (Retry, Spot, vec![zone.clone()], Some((Spot, true))),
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

#[tokio::test]
async fn released_launch_reports_failure_and_deletes_only_the_failed_instance() {
    let mut ni = worker();
    ni.status = Some(status::launch_status(
        &ni,
        STATUS_FALSE,
        "terminated".into(),
    ));
    assert!(has_condition(&ni, FAILED));
    assert!(has_condition(&ni, RELEASED));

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

#[derive(Debug, thiserror::Error)]
#[error("{0:?}")]
struct Failure(LaunchFailure);

struct Fleet {
    spot: LaunchFailure,
    on_demand: Result<(), LaunchFailure>,
    visible: Mutex<Result<bool, LaunchFailure>>,
    terminating: AtomicBool,
    calls: Mutex<Vec<&'static str>>,
}

fn instance() -> CloudInstance {
    CloudInstance {
        id: "i-test".into(),
        instance_type: Some("worker".into()),
        zone: Some("zone-a".into()),
        image_id: None,
        annotations: BTreeMap::new(),
        capacity_type: OnDemand,
        power_state: PowerState::Running,
    }
}

impl InstanceProvider for Fleet {
    type Template = ServiceCIDR;
    type Request = CapacityType;
    type Error = Failure;

    fn template_snapshot(_: &ServiceCIDR) -> String {
        "{}".into()
    }

    async fn plan_instance(
        &self,
        _: &NodeInstance,
        _: &ServiceCIDR,
        capacity: CapacityType,
    ) -> Result<CapacityType, Failure> {
        Ok(capacity)
    }

    async fn create_instance(&self, capacity: CapacityType) -> Result<CloudInstance, Failure> {
        self.calls.lock().unwrap().push(capacity.as_str());
        if capacity == Spot {
            return Err(Failure(self.spot));
        }
        self.on_demand.map_err(Failure)?;
        Ok(instance())
    }

    fn launch_failure(error: &Failure) -> LaunchFailure {
        error.0
    }

    async fn get_instance(
        &self,
        uid: &str,
        id: Option<&str>,
    ) -> Result<Option<CloudInstance>, Failure> {
        assert_eq!(uid, "worker-uid");
        if let Some(id) = id {
            assert_eq!(id, "i-test");
            self.calls.lock().unwrap().push("by-id");
            return Ok(Some(instance()));
        }
        self.calls.lock().unwrap().push("by-uid");
        Ok(self
            .visible
            .lock()
            .unwrap()
            .map_err(Failure)?
            .then(instance))
    }

    async fn terminate_instance(&self, _: &str, id: &str) -> Result<Termination, Failure> {
        assert_eq!(id, "i-test");
        self.calls.lock().unwrap().push("terminate");
        if self.terminating.load(Ordering::Relaxed) {
            return Ok(Termination::InProgress);
        }
        Ok(Termination::Terminated)
    }

    async fn resolve_launch(
        &self,
        _: &ServiceCIDR,
        _: &CloudInstance,
        _: Option<&str>,
    ) -> Result<InstanceResources, Failure> {
        Ok(InstanceResources {
            capacity: instance_type::Capacity::new(2, 4096),
            allocatable: Default::default(),
            cpu_ratio: None,
        })
    }

    async fn registration_labels(&self, _: &str) -> Option<BTreeMap<String, String>> {
        unreachable!()
    }

    fn provider_id(&self, _: &str, id: &str) -> String {
        id.into()
    }
    fn instance_id(provider_id: &str) -> Option<&str> {
        Some(provider_id)
    }
}

fn launch_controller(
    spot: LaunchFailure,
    on_demand: Result<(), LaunchFailure>,
) -> (Controller<Fleet>, Arc<Mutex<NodeInstance>>) {
    let mut ni = worker();
    ni.finalizers_mut().push(FINALIZER.into());
    let current = Arc::new(Mutex::new(ni));
    let saved = current.clone();
    let service = tower::service_fn(move |req: http::Request<Body>| {
        let saved = saved.clone();
        async move {
            let bytes = req.into_body().collect_bytes().await.unwrap();
            *saved.lock().unwrap() = serde_json::from_slice(&bytes).unwrap();
            Ok::<_, Infallible>(http::Response::new(Body::from(bytes)))
        }
    });
    let client = Client::new(service, "default");
    let mut template = ServiceCIDR::default();
    template.metadata.name = Some("default".into());
    let controller = Controller {
        cpu_normalization: super::cpu_normalization::Readiness::new(
            &mut crate::runtime::Manager::default(),
            &client,
        ),
        api: Api::all(client.clone()),
        node_api: Api::all(client.clone()),
        pod_api: Api::all(client.clone()),
        attachment_api: Api::all(client.clone()),
        attachments: LiveList::default(),
        registrations: Arc::new(Registrations::new(synced([]))),
        events: Recorder::new(client, FINALIZER.into()),
        pools: synced([]),
        templates: synced([template]),
        launches: Mutex::default(),
        provider: Arc::new(Fleet {
            spot,
            on_demand,
            visible: Mutex::new(Ok(false)),
            terminating: AtomicBool::new(false),
            calls: Mutex::default(),
        }),
    };
    (controller, current)
}

#[tokio::test(start_paused = true)]
async fn spot_shortage_falls_back_once_in_the_same_reconcile() {
    for result in [Ok(()), Err(Capacity)] {
        let (controller, saved) = launch_controller(Capacity, result);
        let ni = saved.lock().unwrap().clone();
        let started = tokio::time::Instant::now();
        let action = controller.reconcile_launch(&ni).await.unwrap();
        assert_eq!(started.elapsed(), Duration::ZERO);
        if result.is_ok() {
            assert_eq!(action, Action::await_change());
            assert_eq!(
                *controller.provider.calls.lock().unwrap(),
                ["by-uid", "spot", "on-demand", "by-id"]
            );
            let launched = saved.lock().unwrap();
            assert!(has_condition(&launched, LAUNCHED));
            assert_eq!(
                launched.status.as_ref().unwrap().provider_id.as_deref(),
                Some("i-test")
            );
        } else {
            tokio::time::advance(Duration::from_secs(180)).await;
            controller.reconcile_launch(&ni).await.unwrap();
            assert!(has_condition(&saved.lock().unwrap(), RELEASED));
            assert_eq!(
                *controller.provider.calls.lock().unwrap(),
                ["by-uid", "spot", "on-demand"]
            );
        }
    }
}

#[tokio::test(start_paused = true)]
async fn uncertain_fallback_retries_only_on_demand_after_a_successful_empty_lookup() {
    for seconds in [29, 30, 299, 300] {
        let (controller, saved) = launch_controller(Capacity, Err(Unknown));
        let ni = saved.lock().unwrap().clone();
        controller.reconcile_launch(&ni).await.unwrap();
        tokio::time::advance(Duration::from_secs(seconds)).await;
        let fleet = &controller.provider;
        *fleet.visible.lock().unwrap() = Err(Unknown);
        controller.reconcile_launch(&ni).await.unwrap();
        *fleet.visible.lock().unwrap() = Ok(false);
        controller.reconcile_launch(&ni).await.unwrap();
        let mut expected = vec!["by-uid", "spot", "on-demand", "by-uid", "by-uid"];
        if (30..300).contains(&seconds) {
            expected.push("on-demand");
            tokio::time::advance(RETRY_INTERVAL).await;
            controller.reconcile_launch(&ni).await.unwrap();
            expected.push("by-uid");
        }
        assert_eq!(*fleet.calls.lock().unwrap(), expected, "at {seconds}s");
    }
}

#[tokio::test(start_paused = true)]
async fn cleanup_after_an_unknown_launch_retries_lookup_errors_and_accepts_an_empty_result() {
    let (controller, saved) = launch_controller(Unknown, Ok(()));
    let mut ni = saved.lock().unwrap().clone();
    controller.reconcile_launch(&ni).await.unwrap();
    assert_eq!(
        *controller.provider.calls.lock().unwrap(),
        ["by-uid", "spot"]
    );
    ni.metadata.deletion_timestamp = Some(Time(Timestamp::now()));
    let fleet = &controller.provider;
    *fleet.visible.lock().unwrap() = Err(Unknown);
    assert!(matches!(
        controller.cleanup(&ni).await,
        Err(Error::Instance(_))
    ));
    *fleet.visible.lock().unwrap() = Ok(false);
    controller.cleanup(&ni).await.unwrap();
    assert_eq!(
        *fleet.calls.lock().unwrap(),
        ["by-uid", "spot", "by-uid", "by-uid"]
    );
}

#[tokio::test(start_paused = true)]
async fn cleanup_keeps_the_unpublished_id_until_termination_completes() {
    let (controller, saved) = launch_controller(Capacity, Ok(()));
    let mut ni = saved.lock().unwrap().clone();
    // The deletion event arrives before the watch sees the providerID update.
    controller.reconcile_launch(&ni).await.unwrap();
    ni.metadata.deletion_timestamp = Some(Time(Timestamp::now()));
    let fleet = &controller.provider;
    fleet.calls.lock().unwrap().clear();
    fleet.terminating.store(true, Ordering::Relaxed);
    assert!(matches!(
        controller.cleanup(&ni).await,
        Err(Error::Terminating)
    ));

    fleet.terminating.store(false, Ordering::Relaxed);
    controller.cleanup(&ni).await.unwrap();
    assert_eq!(*fleet.calls.lock().unwrap(), ["terminate", "terminate"]);
}

#[tokio::test(start_paused = true)]
async fn restart_recovers_or_cleans_up_by_uid_without_creating_another_instance() {
    for deleting in [false, true] {
        let (restarted, saved) = launch_controller(Unknown, Ok(()));
        let fleet = &restarted.provider;
        *fleet.visible.lock().unwrap() = Ok(true);
        let mut ni = saved.lock().unwrap().clone();
        if deleting {
            ni.metadata.deletion_timestamp = Some(Time(Timestamp::now()));
            restarted.cleanup(&ni).await.unwrap();
            assert_eq!(*fleet.calls.lock().unwrap(), ["by-uid", "terminate"]);
        } else {
            restarted.reconcile_launch(&ni).await.unwrap();
            assert!(has_condition(&saved.lock().unwrap(), LAUNCHED));
            assert_eq!(*fleet.calls.lock().unwrap(), ["by-uid"]);
        }
    }
}
