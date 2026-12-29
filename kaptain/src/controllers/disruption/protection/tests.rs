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
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use http::{Method, StatusCode};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::Time;
use kaptain_api::core::v1alpha1::node_pool::DisruptionReason::{Drifted, Empty};
use kube::client::Body;
use kube::{Api, Client};
use tokio::time::Instant;

use super::super::tests::{
    controller, drifted_worker, planner, pool, ready_pool, second_worker, waiting_for, worker,
    workload,
};
use super::super::{Activity, Snapshot, VALIDATION_DELAY, Waiting, active_pools};
use super::events::{BLOCKED, INVALID, MAX_EVENTS_PER_SCAN, PUBLISH_TIMEOUT};
use super::*;
use crate::controllers::tests::synced;
use crate::providers::aws::test_provider;

#[test]
fn protection_matches_whole_reasons_and_expires_from_pod_start() {
    use Decision::{Allow, Block, Invalid, Until};

    let mut pod = workload();
    let start = Timestamp::UNIX_EPOCH;
    let end = start + Duration::from_hours(2);
    assert_eq!(evaluate("2h", "Cheaper", Some(&pod), start), Block);
    pod.status.get_or_insert_default().start_time = Some(Time(start));
    for (value, reason, expected) in [
        ("true", "Retiring", Block),
        ("false", "Drifted", Allow),
        ("Cheaper, Drifted,Cheaper", "Drifted", Block),
        ("Cheaper,Drifted", "Retiring", Allow),
        ("Cheaper,Drift", "Cheaper", Invalid),
        ("Cheaper,2h", "Cheaper", Invalid),
        ("Cheaper,", "Cheaper", Invalid),
        ("2h", "Retiring", Until(end)),
    ] {
        assert_eq!(
            evaluate(value, reason, Some(&pod), start),
            expected,
            "{value}"
        );
    }
    assert_eq!(evaluate("2h", "Retiring", Some(&pod), end), Allow);
    assert_eq!(evaluate("2h", "Empty", None, start), Invalid);
}

#[test]
fn protected_empty_node_does_not_consume_another_nodes_slot() {
    let (first, mut node) = worker();
    let (second, other) = second_worker(first.clone(), node.clone());
    node.annotations_mut().insert(KEY.into(), "Empty".into());
    let nodes = [Arc::new(node), Arc::new(other)];
    let instances = [Arc::new(first), Arc::new(second)];
    let pools = [Arc::new(pool())];
    let snapshot = Snapshot::new(&instances, &nodes, &[]);
    let active = active_pools(&pools);
    let activity = Activity::default();
    let now = Timestamp::now();
    let mut waiting = Waiting::default();
    snapshot.select(&active, &activity, &mut waiting, now);
    let mut selected = snapshot.select(&active, &activity, &mut waiting, now + VALIDATION_DELAY);
    let candidates = selected.take(Empty);
    assert_eq!(candidates["workers"].len(), 1);
    assert_eq!(candidates["workers"][0].node_name, "node-b");
}

#[tokio::test]
async fn reports_the_blocking_pod_once_and_retries_failed_warnings() {
    let (ni, mut node) = drifted_worker();
    node.annotations_mut().insert(KEY.into(), "2h".into());
    let mut pod = workload();
    pod.annotations_mut()
        .insert(KEY.into(), "Cheaper, Drifted".into());
    let (tx, mut events) = tokio::sync::mpsc::unbounded_channel();
    let fail_warning = AtomicBool::new(true);
    let mut c = controller(move |method, path, body| {
        assert_eq!(
            (method, path),
            (
                Method::POST,
                "/apis/events.k8s.io/v1/namespaces/default/events"
            )
        );
        if body["reason"] == INVALID && fail_warning.swap(false, Ordering::Relaxed) {
            return Err(StatusCode::SERVICE_UNAVAILABLE);
        }
        tx.send(body.clone()).unwrap();
        Ok(body)
    });
    let mut waiting = waiting_for(Drifted, &ni);
    c.pools = synced([ready_pool()]);
    c.instances = synced([ni]);
    c.nodes = synced([node]);
    let mut other = pod.clone();
    other.metadata.name = Some("worker".into());
    c.pods = synced([other, pod]);
    let mut planner = planner(&c, test_provider(), None);
    for _ in 0..3 {
        c.scan(&mut waiting, &mut planner).await.unwrap();
    }
    let blocked = events.try_recv().unwrap();
    let warning = events.try_recv().unwrap();
    assert_eq!(blocked["reason"], BLOCKED);
    assert_eq!(blocked["regarding"]["name"], "node");
    assert_eq!(blocked["related"]["name"], "api");
    assert!(
        blocked["note"]
            .as_str()
            .unwrap()
            .contains("default/api blocks Drifted")
    );
    assert_eq!(warning["reason"], INVALID);
    assert_eq!(warning["type"], "Warning");
    assert!(events.try_recv().is_err());
}

#[tokio::test]
async fn event_limit_defers_reports_without_allowing_protected_nodes() {
    let (tx, events) = tokio::sync::mpsc::unbounded_channel();
    let mut c = controller(move |_, _, body| {
        tx.send(()).unwrap();
        Ok(body)
    });
    let nodes: Vec<_> = (0..=MAX_EVENTS_PER_SCAN)
        .map(|i| {
            let mut node = Node::default();
            node.metadata.name = Some(format!("worker-{i}"));
            node.metadata.uid = node.metadata.name.clone();
            node.annotations_mut().insert(KEY.into(), "true".into());
            node
        })
        .collect();
    for expected in [MAX_EVENTS_PER_SCAN, nodes.len()] {
        let mut notices = Notices::default();
        for node in &nodes {
            assert!(notices.blocked(node, &[], "Empty", Timestamp::now()));
        }
        c.publish_notices(notices).await;
        assert_eq!(events.len(), expected);
    }
}

#[tokio::test(start_paused = true)]
async fn stalled_events_share_one_deadline_and_can_be_retried() {
    let mut c = controller(|_, _, body| Ok(body));
    let service = tower::service_fn(|_: http::Request<Body>| {
        std::future::pending::<Result<http::Response<Body>, Infallible>>()
    });
    let healthy = std::mem::replace(&mut c.node_api, Api::all(Client::new(service, "default")));
    let (_, mut node) = worker();
    node.annotations_mut().insert(KEY.into(), "true".into());
    let batch = || {
        let mut notices = Notices::default();
        notices.blocked(&node, &[], "Empty", Timestamp::now());
        notices.blocked(&node, &[], "Drifted", Timestamp::now());
        notices
    };
    let start = Instant::now();
    c.publish_notices(batch()).await;
    assert_eq!(start.elapsed(), PUBLISH_TIMEOUT);
    assert!(c.recent_notices.is_empty());
    c.node_api = healthy;
    c.publish_notices(batch()).await;
    assert_eq!(c.recent_notices.len(), 2);
}
