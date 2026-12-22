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
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use k8s_openapi::api::core::v1::Node;
use k8s_openapi::apimachinery::pkg::api::resource::Quantity;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::Time;
use k8s_openapi::jiff::Timestamp;
use kaptain_api::v1alpha1::NodeInstance;
use kaptain_api::v1alpha1::node_pool::{Requirement, RequirementOperator};
use kube::client::Body;
use kube::runtime::events::Recorder;
use kube::runtime::reflector;
use kube::runtime::watcher::Event;
use kube::{Api, Client, ResourceExt};
use serde_json::{Value, json};

use super::launch::{can_replay, retry_choice};
use super::registration::{Registration, node_patch, registration};
use super::{ATTEMPT, Cleanup, FINALIZER, Registrations, cleanup_target, status};
use crate::controllers::conditions::{
    FAILED, INITIALIZATION_TIMEOUT, INITIALIZED, LAUNCHED, NODE_NOT_READY, READY, REGISTERED,
    REGISTRATION_TIMEOUT, RESOURCE_NOT_REGISTERED, STARTUP_TAINTS_EXIST, STATUS_FALSE, STATUS_TRUE,
    current_condition, has_condition,
};
use crate::labels::{LABEL_CAPACITY_TYPE, LABEL_INSTANCE_FAMILY, LABEL_REGISTERED, LABEL_ZONE};
use crate::model::instance_type::CapacityType::{OnDemand, Spot};
use crate::providers::aws::instance::LaunchFailure::{Capacity, Throttled, Unknown};
use crate::runtime::SharedStore;

fn worker() -> NodeInstance {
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
    assert!(
        matches!(cleanup_target(&ni).unwrap(), Cleanup::Instance { id, observed: true } if id == "i-test")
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
fn replacement_waits_for_uncordon_and_taint_removal() {
    use k8s_openapi::api::core::v1::Taint;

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
    let node = worker_node();
    let labels = [(LABEL_INSTANCE_FAMILY.into(), "g5".into())].into();
    let patch = node_patch(&ni, &node, labels, false).unwrap();
    assert_eq!(patch["metadata"]["resourceVersion"], "42");
    assert_eq!(patch["metadata"]["labels"][LABEL_REGISTERED], "true");
    assert_eq!(patch["metadata"]["labels"][LABEL_INSTANCE_FAMILY], "g5");
    assert_eq!(
        patch["spec"]["taints"],
        json!([{"key":"dedicated", "effect":"NoSchedule"}])
    );
    let mut other = node.clone();
    other.metadata.name = Some("other".into());
    let duplicates = [Arc::new(node), Arc::new(other)];
    let now = Time(Timestamp::from_second(901).unwrap());
    assert!(matches!(
        registration(&ni, &duplicates, &now),
        Some(Registration::Multiple)
    ));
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
        async {
            let list =
                json!({"apiVersion":"v1","kind":"NodeList","metadata":{}, "items":[worker_node()]});
            let body = Body::from(serde_json::to_vec(&list).unwrap());
            Ok::<_, std::convert::Infallible>(http::Response::new(body))
        }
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
        cleanup_target(&ni).unwrap(),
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
    assert!(matches!(cleanup_target(&ni).unwrap(), Cleanup::Released));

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
            Ok::<_, std::convert::Infallible>(http::Response::new(response))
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
