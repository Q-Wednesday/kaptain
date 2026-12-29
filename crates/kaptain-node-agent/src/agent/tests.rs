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
use std::time::Duration;

use http::{Method, Request, Response, StatusCode};
use http_body_util::BodyExt;
use k8s_openapi::api::core::v1::Node;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::Time;
use k8s_openapi::jiff::Timestamp;
use kaptain_api::interruption::{INTERRUPTION_ANNOTATION, InterruptionKind, InterruptionNotice};
use kube::client::Body;
use kube::{Api, Client, ResourceExt};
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
async fn retries_with_the_latest_node_after_an_update_conflict() {
    let (tx, mut writes) = tokio::sync::mpsc::unbounded_channel();
    let mut version = 0;
    let service = tower::service_fn(move |req: Request<Body>| {
        assert_eq!(req.uri().path(), "/api/v1/nodes/spot-node-1");
        if req.method() == Method::GET {
            version += 1;
        }
        let current = version.to_string();
        let tx = tx.clone();
        async move {
            let response = match req.method().clone() {
                Method::GET => json_response(
                    StatusCode::OK,
                    json!({
                        "metadata": {"name": "spot-node-1", "resourceVersion": current,
                                     "annotations": {"other": current}}
                    }),
                ),
                Method::PUT => {
                    let bytes = req.into_body().collect().await.unwrap().to_bytes();
                    let node: Node = serde_json::from_slice(&bytes).unwrap();
                    assert_eq!(node.resource_version().as_ref(), Some(&current));
                    assert_eq!(node.annotations()["other"], current);
                    tx.send(node.annotations()[INTERRUPTION_ANNOTATION].clone())
                        .unwrap();
                    if current == "1" {
                        json_response(
                            StatusCode::CONFLICT,
                            json!({"status":"Failure","reason":"Conflict","code":409}),
                        )
                    } else {
                        json_response(StatusCode::OK, json!(node))
                    }
                }
                other => panic!("unexpected request {other:?}"),
            };
            Ok::<_, Infallible>(response)
        }
    });

    let nodes = Api::all(Client::new(service, "default"));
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
    assert_eq!(writes.try_recv().unwrap(), expected);
    assert_eq!(writes.try_recv().unwrap(), expected);
}

#[tokio::test]
async fn stops_cleanly_when_node_is_missing() {
    let service = tower::service_fn(|req: Request<Body>| async move {
        assert_eq!(req.method(), Method::GET);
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
