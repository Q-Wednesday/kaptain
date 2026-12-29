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

use http::{Method, Request, Response};
use kube::Client;
use kube::client::Body;
use serde_json::{Value, json};

use super::*;

fn signal() -> CpuNormalizationReadiness {
    CpuNormalizationReadiness {
        node_uid: "node-1".into(),
        pod_name: "agent-1".into(),
        pod_uid: "pod-1".into(),
        baseline: "m5.large".into(),
        ratio: "1.25".into(),
        reported_at: Timestamp::now().as_second(),
    }
}

fn worker() -> Value {
    json!({
        "apiVersion":"v1","kind":"Node",
        "metadata":{"name":"worker","uid":"node-1","resourceVersion":"1",
            "labels":{"kaptain.sh/registered":"true"},
            "annotations":{"kaptain.sh/cpu-normalization-ratio":"1.25","keep":"value"}},
        "spec":{"taints":[{"key":"kaptain.sh/unregistered","effect":"NoExecute"}]}
    })
}

#[tokio::test(start_paused = true)]
async fn retries_a_conflict_with_fresh_metadata_then_stops_after_release() {
    let mut gets = 0;
    let (tx, mut writes) = tokio::sync::mpsc::unbounded_channel();
    let service = tower::service_fn(move |req: Request<Body>| {
        assert_eq!(req.uri().path(), "/api/v1/nodes/worker");
        if req.method() == Method::GET {
            gets += 1;
        }
        let version = gets;
        let tx = tx.clone();
        async move {
            let mut node = worker();
            node["metadata"]["resourceVersion"] = json!(version.to_string());
            let mut response = Response::builder();
            if req.method() == Method::PUT {
                let bytes = req.into_body().collect_bytes().await.unwrap();
                let mut sent: Node = serde_json::from_slice(&bytes).unwrap();
                let value = sent
                    .annotations_mut()
                    .remove(CPU_NORMALIZATION_READY)
                    .unwrap();
                let ready: CpuNormalizationReadiness = serde_json::from_str(&value).unwrap();
                assert_eq!(ready.pod_uid, "pod-1");
                assert_eq!(sent, serde_json::from_value(node.clone()).unwrap());
                tx.send(version).unwrap();
                if version == 1 {
                    response = response.status(409);
                    node = json!({"status":"Failure","reason":"Conflict","code":409});
                }
            } else if version == 2 {
                node["metadata"]["labels"]["kaptain.sh/registered"] = json!("false");
            } else if version == 3 {
                node["metadata"]["annotations"][CPU_NORMALIZATION_RATIO] = json!("0.8");
            } else if version == 5 {
                node["spec"]["taints"] = json!([]);
            }
            assert!(version <= 5);
            Ok::<_, Infallible>(
                response
                    .body(Body::from(node.to_string().into_bytes()))
                    .unwrap(),
            )
        }
    });
    let api = Api::all(Client::new(service, "default"));
    let (_stop, stopped) = oneshot::channel();
    publish(&api, "worker", Some(signal()), stopped).await;
    assert_eq!(writes.try_recv().unwrap(), 1);
    assert_eq!(writes.try_recv().unwrap(), 4);
    assert!(writes.try_recv().is_err());
}

#[tokio::test]
async fn never_changes_a_replaced_node_or_withdraws_another_pods_report() {
    let mut replacement = signal();
    replacement.pod_uid = "other".into();
    let service = tower::service_fn(move |req: Request<Body>| {
        assert_eq!(req.method(), Method::GET);
        let mut node = worker();
        node["metadata"]["annotations"][CPU_NORMALIZATION_READY] =
            json!(serde_json::to_string(&replacement).unwrap());
        async move { Ok::<_, Infallible>(Response::new(Body::from(node.to_string().into_bytes()))) }
    });
    let api = Api::all(Client::new(service, "default"));
    let mut report = signal();
    withdraw(&api, "worker", &report).await.unwrap();
    report.node_uid = "old".into();
    let (_stop, stopped) = oneshot::channel();
    publish(&api, "worker", Some(report), stopped).await;
}

#[tokio::test(start_paused = true)]
async fn disconnect_during_first_put_waits_for_commit_before_withdrawal() {
    let (tx, mut requests) = tokio::sync::mpsc::unbounded_channel();
    let service = tower::service_fn(move |req: Request<Body>| {
        let (reply, response) = oneshot::channel();
        tx.send((req, reply)).unwrap();
        async move { Ok::<_, Infallible>(Response::new(response.await.unwrap())) }
    });
    let nodes = Api::all(Client::new(service, "default"));
    let (stop, stopped) = oneshot::channel();
    let send = |reply: oneshot::Sender<Body>, node: &Value| {
        reply
            .send(Body::from(node.to_string().into_bytes()))
            .unwrap();
    };
    let server = async {
        let (get, reply) = requests.recv().await.unwrap();
        assert_eq!(get.method(), Method::GET);
        send(reply, &worker());
        let (put, commit) = requests.recv().await.unwrap();
        assert_eq!(put.method(), Method::PUT);
        let mut node: Value =
            serde_json::from_slice(&put.into_body().collect_bytes().await.unwrap()).unwrap();
        assert!(node["metadata"]["annotations"][CPU_NORMALIZATION_READY].is_string());
        stop.send(()).unwrap();
        tokio::time::advance(RETRY).await;
        assert!(
            requests.try_recv().is_err(),
            "withdrawal raced the first PUT"
        );
        node["metadata"]["resourceVersion"] = json!("2");
        send(commit, &node);
        let (get, reply) = requests.recv().await.unwrap();
        assert_eq!(get.method(), Method::GET);
        send(reply, &node);
        let (delete, reply) = requests.recv().await.unwrap();
        assert_eq!(delete.method(), Method::PUT);
        let mut expected = worker();
        expected["metadata"]["resourceVersion"] = json!("2");
        let result: Value =
            serde_json::from_slice(&delete.into_body().collect_bytes().await.unwrap()).unwrap();
        assert_eq!(result, expected);
        send(reply, &result);
    };
    timeout(RENEW, async {
        tokio::join!(publish(&nodes, "worker", Some(signal()), stopped), server);
    })
    .await
    .unwrap();
    assert!(requests.try_recv().is_err());
}
