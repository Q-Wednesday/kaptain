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

use k8s_openapi::apimachinery::pkg::api::resource::Quantity;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::Time;
use kube::client::Body;
use kube::runtime::events::Recorder;
use serde_json::{Value, json};

use super::*;
use crate::controllers::conditions::READY;
use crate::controllers::node_instance::registration::{Registration, registration};
use crate::controllers::node_instance::status::node_status;
use crate::controllers::node_instance::{Controller, FINALIZER, LiveList, Registrations};
use crate::controllers::tests::synced;

fn worker() -> (NodeInstance, Node) {
    let mut ni = crate::controllers::node_instance::tests::worker();
    ni.spec.cpu_normalization_baseline = Some("m5.large".into());
    ni.spec
        .requests
        .insert(RESOURCE_CPU.into(), Quantity("2412m".into()));
    let mut node: Node = serde_json::from_value(json!({
        "metadata":{"name":"worker","uid":"node-1","resourceVersion":"41",
            "labels":{"kaptain.sh/registered":"true"},
            "annotations":{"kaptain.sh/original-allocatable-cpu":"1930m",
                "kaptain.sh/cpu-normalization-ratio":"1.25"}},
        "spec":{"taints":[
            {"key":"kaptain.sh/unregistered","effect":"NoExecute"},
            {"key":"other","effect":"NoExecute"},
            {"key":"kaptain.sh/unregistered","effect":"NoSchedule"}
        ]},
        "status":{"conditions":[{"type":"Ready","status":"True"}],"allocatable":{"cpu":"2412m"}}
    }))
    .unwrap();
    node.annotations_mut().insert(
        CPU_NORMALIZATION_READY.into(),
        json!({
            "nodeUID":"node-1","podName":"agent-1","podUID":"pod-1","baseline":"m5.large",
            "ratio":"1.25","reportedAt":Timestamp::now().as_second()
        })
        .to_string(),
    );
    let step = Registration::Matched {
        node: &node,
        blocker: Some(("StartupTaintsExist", String::new())),
    };
    let mut status = node_status(&ni, &step, &Time(Timestamp::UNIX_EPOCH));
    status.cpu_normalization_ratio = Some("1.25".into());
    ni.status = Some(status);
    (ni, node)
}

fn agent() -> Value {
    json!({
        "metadata":{"name":"agent-1","uid":"pod-1","namespace":"system","ownerReferences":[
            {"apiVersion":"apps/v1","kind":"DaemonSet","controller":true,"name":"kaptain-node-agent","uid":"ds-1"}
        ]},
        "spec":{"nodeName":"worker","serviceAccountName":"kaptain-node-agent"},
        "status":{"phase":"Running","containerStatuses":[{"name":"kaptain-node-agent","ready":true,
            "state":{"running":{"startedAt":"2025-01-01T00:00:00Z"}}}]}
    })
}

fn gate(pod: Value) -> Readiness {
    Readiness {
        namespace: "system".into(),
        pods: synced([serde_json::from_value(pod).unwrap()]),
        sets: synced([serde_json::from_value(json!({
            "metadata":{"namespace":"system","name":"kaptain-node-agent","uid":"ds-1"}
        }))
        .unwrap()]),
    }
}

#[tokio::test]
async fn release_consumes_only_the_report_and_bootstrap_taint_and_recovers_after_timeout() {
    let (ni, node) = worker();
    let now = Time(Timestamp::now());
    let nodes = [Arc::new(node.clone())];
    assert!(matches!(
        registration(&ni, &nodes, &now),
        Some(Registration::InitializationTimedOut)
    ));
    let gate = gate(agent());
    let released = gate.release(&ni, &node).unwrap();
    let mut expected = node.clone();
    expected.annotations_mut().remove(CPU_NORMALIZATION_READY);
    expected
        .spec
        .as_mut()
        .unwrap()
        .taints
        .as_mut()
        .unwrap()
        .remove(0);
    assert_eq!(released, expected);
    assert!(gate.release(&ni, &released).is_none());
    let nodes = [Arc::new(released)];
    let step = registration(&ni, &nodes, &now).unwrap();
    let mut ready = ni.clone();
    ready.status = Some(node_status(&ni, &step, &now));
    assert!(has_condition(&ready, READY));
}

#[tokio::test]
async fn stale_or_unrelated_sessions_cannot_release_the_node() {
    let (ni, node) = worker();
    let gate = gate(agent());
    let mut missing = node.clone();
    missing.annotations_mut().remove(CPU_NORMALIZATION_READY);
    assert!(gate.release(&ni, &missing).is_none());
    let now = Timestamp::now().as_second();
    for (key, value) in [
        ("podUID", json!("old")),
        ("nodeUID", json!("other")),
        ("podName", json!("other")),
        ("baseline", json!("other")),
        ("ratio", json!("1")),
        ("reportedAt", json!(now - 30)),
        ("reportedAt", json!(now + 120)),
    ] {
        let mut stale = node.clone();
        let mut report: Value =
            serde_json::from_str(&node.annotations()[CPU_NORMALIZATION_READY]).unwrap();
        report[key] = value;
        stale
            .annotations_mut()
            .insert(CPU_NORMALIZATION_READY.into(), report.to_string());
        assert!(gate.release(&ni, &stale).is_none(), "{key}");
    }
}

#[tokio::test]
async fn requires_the_live_agent_of_the_current_daemonset_on_this_node() {
    let (ni, node) = worker();
    for (key, value) in [
        ("/metadata/namespace", json!("default")),
        ("/metadata/ownerReferences/0/uid", json!("old")),
        ("/metadata/ownerReferences/0/controller", json!(false)),
        ("/spec/nodeName", json!("other")),
        ("/status/containerStatuses/0/name", json!("sidecar")),
        ("/status/containerStatuses/0/ready", json!(false)),
        ("/status/containerStatuses/0/state", json!({"waiting": {}})),
        (
            "/status/containerStatuses/0/state/running/startedAt",
            json!("2100-01-01T00:00:00Z"),
        ),
    ] {
        let mut pod = agent();
        *pod.pointer_mut(key).unwrap() = value;
        assert!(gate(pod).release(&ni, &node).is_none(), "{key}");
    }
    let mut deleting = agent();
    deleting["metadata"]["deletionTimestamp"] = json!("2026-01-01T00:00:00Z");
    assert!(gate(deleting).release(&ni, &node).is_none());
    let mut unavailable = gate(agent());
    unavailable.sets = synced([]);
    assert!(unavailable.release(&ni, &node).is_none());
}

#[tokio::test]
async fn matches_the_controller_uid_without_requiring_a_fixed_service_account() {
    let (ni, node) = worker();
    let mut pod = agent();
    pod["spec"]["serviceAccountName"] = json!("custom-agent");
    pod["status"]["phase"] = Value::Null;
    assert!(gate(pod).release(&ni, &node).is_some());
}

#[tokio::test]
async fn a_restarted_agent_needs_a_report_after_its_start_second() {
    let (ni, mut node) = worker();
    let mut report: Value =
        serde_json::from_str(&node.annotations()[CPU_NORMALIZATION_READY]).unwrap();
    let start = report["reportedAt"].as_i64().unwrap() - 1;
    let mut pod = agent();
    pod["status"]["containerStatuses"][0]["state"]["running"]["startedAt"] =
        json!(Time(Timestamp::from_second(start).unwrap()));
    report["reportedAt"] = json!(start);
    node.annotations_mut()
        .insert(CPU_NORMALIZATION_READY.into(), report.to_string());
    assert!(gate(pod.clone()).release(&ni, &node).is_some());

    pod["status"]["containerStatuses"][0]["restartCount"] = json!(1);
    let restarted = gate(pod);
    assert!(restarted.release(&ni, &node).is_none());
    report["reportedAt"] = json!(start + 1);
    node.annotations_mut()
        .insert(CPU_NORMALIZATION_READY.into(), report.to_string());
    assert!(restarted.release(&ni, &node).is_some());
}

#[tokio::test]
async fn actual_cpu_must_match_the_webhook_and_cover_planned_requests() {
    let (mut ni, mut node) = worker();
    let gate = gate(agent());
    let mut raw = node.clone();
    raw.annotations_mut().remove(ORIGINAL_CPU);
    assert!(gate.release(&ni, &raw).is_none());
    for (ratio, actual, requested, ok) in [
        ("1.25", "1930m", "1000m", false),
        ("1.25", "2412m", "2413m", false),
        ("1.25", "2412m", "2412m", true),
        ("0.8", "1544m", "1500m", true),
        ("1", "1930m", "1930m", true),
        ("0", "0", "0", false),
        ("bad", "1930m", "1000m", false),
    ] {
        ni.status.as_mut().unwrap().cpu_normalization_ratio = Some(ratio.into());
        ni.spec
            .requests
            .insert(RESOURCE_CPU.into(), Quantity(requested.into()));
        node.annotations_mut()
            .insert(CPU_NORMALIZATION_RATIO.into(), ratio.into());
        node.status
            .as_mut()
            .unwrap()
            .allocatable
            .as_mut()
            .unwrap()
            .insert(RESOURCE_CPU.into(), Quantity(actual.into()));
        assert_eq!(
            capacity_ready(&ni, &node),
            ok,
            "{ratio} {actual} {requested}"
        );
    }
    let (mut ni, node) = worker();
    ni.spec.cpu_normalization_baseline = None;
    assert!(gate.release(&ni, &node).is_none());
}

#[tokio::test]
async fn reconcile_uses_the_cached_agent_and_a_single_versioned_node_update() {
    let (mut ni, mut node) = worker();
    let provider = "aws:///us-east-1a/i-test";
    ni.status.as_mut().unwrap().provider_id = Some(provider.into());
    node.spec.as_mut().unwrap().provider_id = Some(provider.into());
    node.finalizers_mut().push(FINALIZER.into());
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let service = tower::service_fn(move |request: http::Request<Body>| {
        let tx = tx.clone();
        async move {
            assert_eq!(request.method(), http::Method::PUT);
            assert_eq!(request.uri().path(), "/api/v1/nodes/worker");
            let bytes = request.into_body().collect_bytes().await.unwrap();
            tx.send(serde_json::from_slice::<Node>(&bytes).unwrap())
                .unwrap();
            Ok::<_, Infallible>(http::Response::new(Body::from(bytes)))
        }
    });
    let client = Client::new(service, "system");
    let controller = Controller {
        cpu_normalization: gate(agent()),
        registrations: Arc::new(Registrations::new(synced([node]))),
        api: Api::all(client.clone()),
        node_api: Api::all(client.clone()),
        pod_api: Api::all(client.clone()),
        attachment_api: Api::all(client.clone()),
        attachments: LiveList::default(),
        events: Recorder::new(client, FINALIZER.into()),
        pools: synced([]),
        templates: synced([]),
        launches: Default::default(),
        provider: Arc::new(crate::providers::aws::test_provider()),
    };
    controller.reconcile_node(&ni).await.unwrap();
    let released = rx.try_recv().unwrap();
    assert_eq!(released.resource_version().as_deref(), Some("41"));
    assert!(!unregistered(&released));
    assert!(!released.annotations().contains_key(CPU_NORMALIZATION_READY));
    assert!(rx.try_recv().is_err());
}
