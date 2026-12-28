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
use std::sync::{Arc, Mutex as StdMutex};

use http::{Method, StatusCode};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::Time;
use k8s_openapi::jiff::Timestamp;
use kaptain_api::v1alpha1::{AWSNodeTemplate, NodeInstance};
use kube::client::Body;
use serde_json::{Value, json};

use super::*;
use crate::controllers::tests::synced;
use crate::labels::{LABEL_CAPACITY_TYPE, LABEL_INSTANCE_TYPE, LABEL_NODE_POOL, LABEL_ZONE};
use crate::model::instance_type::{HourlyPrice, InstanceType};

#[derive(Default)]
struct RecordingCatalog {
    interruptions: StdMutex<Vec<(String, String, CapacityType)>>,
}

impl RecordingCatalog {
    fn recorded(&self) -> Vec<(String, String, CapacityType)> {
        self.interruptions.lock().unwrap().clone()
    }
}

impl InstanceCatalog for RecordingCatalog {
    type Template = AWSNodeTemplate;
    type Snapshot = ();
    type Cached = ();

    async fn snapshot(&self, _: Option<&str>) -> Option<()> {
        Some(())
    }

    fn resolve(_: &(), _: &AWSNodeTemplate, _: Option<()>) -> Option<((), Arc<[InstanceType]>)> {
        Some(((), Arc::from([])))
    }

    fn price(_: &(), _: &str, _: &str, _: CapacityType) -> Option<HourlyPrice> {
        None
    }

    async fn record_interruption(
        &self,
        instance_type: &str,
        zone: &str,
        capacity_type: CapacityType,
    ) {
        self.interruptions.lock().unwrap().push((
            instance_type.to_owned(),
            zone.to_owned(),
            capacity_type,
        ));
    }
}

fn spot_pair() -> (NodeInstance, Node) {
    let ni: NodeInstance = serde_json::from_value(json!({
        "metadata": {
            "name": "worker-spot",
            "uid": "ni-uid",
            "resourceVersion": "7",
            "labels": {
                LABEL_NODE_POOL: "workers",
                LABEL_INSTANCE_TYPE: "m5.large",
                LABEL_ZONE: "us-east-1a",
                LABEL_CAPACITY_TYPE: "spot",
            }
        },
        "spec": {"templateRef": {"kind": "AWSNodeTemplate", "name": "default"}, "requirements": []},
        "status": {
            "nodeName": "node-spot",
            "providerID": "aws:///us-east-1a/i-spot1",
            "powerState": "Running"
        }
    }))
    .unwrap();
    let notice = InterruptionNotice {
        kind: InterruptionKind::Terminate,
        time: Some(Time("2026-12-28T03:02:00Z".parse().unwrap())),
    };
    let node: Node = serde_json::from_value(json!({
        "metadata": {
            "name": "node-spot",
            "uid": "node-uid",
            "resourceVersion": "8",
            "annotations": {
                INTERRUPTION_ANNOTATION: serde_json::to_string(&notice).unwrap(),
            },
            "labels": {
                LABEL_NODE_POOL: "workers",
                LABEL_INSTANCE_TYPE: "m5.large",
                LABEL_ZONE: "us-east-1a",
                LABEL_CAPACITY_TYPE: "spot",
            }
        },
        "spec": {
            "providerID": "aws:///us-east-1a/i-spot1",
            "taints": [{"key": "dedicated", "effect": "NoSchedule"}]
        },
        "status": {"conditions": [{"type": "Ready", "status": "True"}]}
    }))
    .unwrap();
    (ni, node)
}

fn make_controller(
    instances: Vec<NodeInstance>,
    reply: impl Fn(Method, &str, Value) -> Result<Value, StatusCode> + Send + Sync + 'static,
) -> (Controller<RecordingCatalog>, Arc<RecordingCatalog>) {
    let reply = Arc::new(reply);
    let service = tower::service_fn(move |request: http::Request<Body>| {
        let reply = reply.clone();
        async move {
            let (parts, body) = request.into_parts();
            let data = body.collect_bytes().await.unwrap();
            let input = if data.is_empty() {
                Value::Null
            } else {
                serde_json::from_slice(&data).unwrap()
            };
            let (status, value) = match reply(parts.method, parts.uri.path(), input) {
                Ok(value) => (StatusCode::OK, value),
                Err(code) => (
                    code,
                    json!({"kind": "Status", "status": "Failure", "code": code.as_u16()}),
                ),
            };
            let mut response = http::Response::new(Body::from(value.to_string().into_bytes()));
            *response.status_mut() = status;
            Ok::<_, Infallible>(response)
        }
    });
    let client = Client::new(service, "default");
    let catalog = Arc::new(RecordingCatalog::default());
    let controller = Controller {
        catalog: catalog.clone(),
        activity: Activity::default(),
        instances: synced(instances),
        node_api: Api::all(client.clone()),
        instance_api: Api::all(client),
    };
    (controller, catalog)
}

#[tokio::test]
async fn ignores_unannotated_invalid_unmanaged_and_deleting_nodes() {
    let now: Timestamp = "2026-12-28T03:00:00Z".parse().unwrap();
    let (mut deleting_ni, mut node) = spot_pair();
    deleting_ni.metadata.deletion_timestamp = Some(Time(now));
    let deleting_reply = deleting_ni.clone();

    let (c, catalog) = make_controller(vec![deleting_ni], move |method, path, _| {
        match (method, path) {
            (Method::GET, "/apis/kaptain.sh/v1alpha1/nodeinstances/worker-spot") => {
                Ok(json!(deleting_reply))
            }
            other => panic!("unexpected request {other:?}"),
        }
    });

    assert_eq!(
        c.reconcile(Arc::new(node.clone())).await.unwrap(),
        Action::await_change()
    );
    assert_eq!(
        catalog.recorded(),
        vec![("m5.large".into(), "us-east-1a".into(), CapacityType::Spot)]
    );

    node.annotations_mut()
        .insert(INTERRUPTION_ANNOTATION.into(), "{bad-json".into());
    assert_eq!(
        c.reconcile(Arc::new(node)).await.unwrap(),
        Action::await_change()
    );

    let (_, mut unmanaged) = spot_pair();
    unmanaged.spec.as_mut().unwrap().provider_id = Some("aws:///us-east-1a/i-external".into());
    assert_eq!(
        c.reconcile(Arc::new(unmanaged.clone())).await.unwrap(),
        Action::await_change()
    );

    unmanaged.annotations_mut().remove(INTERRUPTION_ANNOTATION);
    assert!(!Controller::<RecordingCatalog>::should_enqueue(&unmanaged));
}

#[tokio::test]
async fn records_shortage_and_deletes_interrupted_instance() {
    let (ni, node) = spot_pair();
    let live_ni = ni.clone();
    let deleted = Arc::new(StdMutex::new(false));
    let deleted_flag = deleted.clone();

    let (c, catalog) = make_controller(vec![ni], move |method, path, _| match (method, path) {
        (Method::GET, "/apis/kaptain.sh/v1alpha1/nodeinstances/worker-spot") => Ok(json!(live_ni)),
        (Method::DELETE, "/apis/kaptain.sh/v1alpha1/nodeinstances/worker-spot") => {
            *deleted_flag.lock().unwrap() = true;
            Ok(json!({"kind": "Status", "status": "Success"}))
        }
        other => panic!("unexpected request {other:?}"),
    });

    assert_eq!(
        c.reconcile(Arc::new(node)).await.unwrap(),
        Action::await_change()
    );
    assert_eq!(
        catalog.recorded(),
        vec![("m5.large".into(), "us-east-1a".into(), CapacityType::Spot)]
    );
    assert!(*deleted.lock().unwrap());
    assert!(c.activity.draining().contains("node-spot"));
}
