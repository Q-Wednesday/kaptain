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
use std::sync::{Arc, Mutex};
use std::time::Duration;

use http::{Method, Request, Response, StatusCode};
use http_body_util::BodyExt;
use k8s_openapi::api::core::v1::Node;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::Time;
use k8s_openapi::jiff::Timestamp;
use kaptain_api::interruption::{INTERRUPTION_ANNOTATION, InterruptionKind, InterruptionNotice};
use kube::client::Body;
use kube::{Api, Client};
use serde_json::{Value, json};

use super::*;

struct StaticProvider(Option<InterruptionNotice>);

impl InterruptionProvider for StaticProvider {
    async fn next_notice(&mut self) -> InterruptionNotice {
        self.0.take().expect("called once")
    }
}

fn sample_notice() -> InterruptionNotice {
    let time: Timestamp = "2026-12-27T14:02:00Z".parse().unwrap();
    InterruptionNotice {
        kind: InterruptionKind::Terminate,
        time: Some(Time(time)),
    }
}

fn json_response(status: StatusCode, body: Value) -> Response<Body> {
    Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .body(Body::from(body.to_string().into_bytes()))
        .unwrap()
}

#[tokio::test]
async fn patches_target_node_and_retries_transient_failure() {
    let calls = Arc::new(Mutex::new(Vec::<(Method, String, Value)>::new()));
    let calls_ref = calls.clone();

    let service = tower::service_fn(move |req: Request<Body>| {
        let calls = calls_ref.clone();
        async move {
            let method = req.method().clone();
            let path = req.uri().path().to_owned();
            let bytes = req.into_body().collect().await.unwrap().to_bytes();
            let body: Value = serde_json::from_slice(&bytes).unwrap();
            let attempt = {
                let mut calls = calls.lock().unwrap();
                calls.push((method, path, body));
                calls.len()
            };
            let response = if attempt == 1 {
                json_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    json!({
                        "kind": "Status",
                        "apiVersion": "v1",
                        "status": "Failure",
                        "message": "apiserver unavailable",
                        "reason": "InternalError",
                        "code": 500
                    }),
                )
            } else {
                json_response(
                    StatusCode::OK,
                    json!({
                        "apiVersion": "v1",
                        "kind": "Node",
                        "metadata": { "name": "spot-node-1" }
                    }),
                )
            };
            Ok::<_, Infallible>(response)
        }
    });

    let nodes: Api<Node> = Api::all(Client::new(service, "default"));
    let notice = sample_notice();
    let expected = serde_json::to_string(&notice).unwrap();
    let mut provider = StaticProvider(Some(notice));

    watch_and_annotate(
        &nodes,
        "spot-node-1",
        &mut provider,
        Duration::from_millis(1),
    )
    .await;

    let recorded = calls.lock().unwrap();
    assert_eq!(recorded.len(), 2);
    assert_eq!(recorded[0].0, Method::PATCH);
    assert_eq!(recorded[0].1, "/api/v1/nodes/spot-node-1");
    assert_eq!(recorded[1].0, Method::PATCH);
    assert_eq!(
        recorded[1].2["metadata"]["annotations"][INTERRUPTION_ANNOTATION],
        json!(expected)
    );
}

#[tokio::test]
async fn stops_cleanly_when_node_is_missing() {
    let service = tower::service_fn(|req: Request<Body>| async move {
        assert_eq!(req.method(), Method::PATCH);
        Ok::<_, Infallible>(json_response(
            StatusCode::NOT_FOUND,
            json!({
                "kind": "Status",
                "apiVersion": "v1",
                "status": "Failure",
                "message": "nodes \"spot-node-1\" not found",
                "reason": "NotFound",
                "code": 404
            }),
        ))
    });

    let nodes: Api<Node> = Api::all(Client::new(service, "default"));
    let mut provider = StaticProvider(Some(sample_notice()));
    watch_and_annotate(
        &nodes,
        "spot-node-1",
        &mut provider,
        Duration::from_millis(1),
    )
    .await;
}
