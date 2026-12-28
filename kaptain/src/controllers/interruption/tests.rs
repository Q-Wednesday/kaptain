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
use kaptain_api::v1alpha1::{AWSNodeTemplate, NodeInstance};
use kube::client::Body;
use serde_json::{Value, json};

use super::replacement::{RECHECK_INTERVAL, REPLACEMENTS_ANNOTATION};
use super::*;
use crate::controllers::conditions::{FAILED, READY};
use crate::controllers::tests::synced;
use crate::labels::{LABEL_CAPACITY_TYPE, LABEL_INSTANCE_TYPE, LABEL_NODE_POOL, LABEL_ZONE};
use crate::model::instance_type::{HourlyPrice, InstanceType};
use crate::model::node::disruption_taints;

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

struct StubScheduler {
    plan: Option<Vec<NodeInstance>>,
    submit_ok: bool,
    simulated_pods: Arc<StdMutex<Vec<Vec<String>>>>,
    submitted: Arc<StdMutex<Vec<Vec<String>>>>,
}

impl StubScheduler {
    fn new(plan: Option<Vec<NodeInstance>>, submit_ok: bool) -> Self {
        Self {
            plan,
            submit_ok,
            simulated_pods: Arc::default(),
            submitted: Arc::default(),
        }
    }
}

impl Simulator for StubScheduler {
    async fn simulate(
        &mut self,
        _sources: &[&str],
        workloads: Vec<Pod>,
    ) -> Option<Vec<NodeInstance>> {
        self.simulated_pods
            .lock()
            .unwrap()
            .push(workloads.iter().map(ResourceExt::name_any).collect());
        self.plan.clone()
    }

    async fn simulate_cheaper(
        &mut self,
        _sources: &[(&NodeInstance, &str)],
        _workloads: Vec<Pod>,
    ) -> Option<Vec<NodeInstance>> {
        unreachable!("interruption controller never uses simulate_cheaper")
    }
}

impl ReplacementWriter for StubScheduler {
    async fn submit_replacements(
        &mut self,
        _sources: &[&str],
        replacements: Vec<NodeInstance>,
    ) -> bool {
        self.submitted
            .lock()
            .unwrap()
            .push(replacements.iter().map(ResourceExt::name_any).collect());
        self.submit_ok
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

fn cordoned(mut node: Node) -> Node {
    let taints = disruption_taints(&node, true);
    let spec = node.spec.as_mut().unwrap();
    spec.unschedulable = Some(true);
    spec.taints = Some(taints);
    node
}

fn replacement_instance(
    name: &str,
    node_name: Option<&str>,
    condition: Option<&str>,
) -> NodeInstance {
    let conditions: Vec<Value> = condition
        .into_iter()
        .map(|kind| {
            json!({
                "type": kind,
                "status": "True",
                "reason": kind,
                "observedGeneration": 1,
                "lastTransitionTime": "2026-12-28T00:00:00Z",
                "message": ""
            })
        })
        .collect();
    serde_json::from_value(json!({
        "metadata": {
            "name": name,
            "uid": format!("{name}-uid"),
            "resourceVersion": "1",
            "generation": 1,
            "labels": {LABEL_NODE_POOL: "workers"}
        },
        "spec": {"templateRef": {"kind": "AWSNodeTemplate", "name": "default"}, "requirements": []},
        "status": {
            "nodeName": node_name,
            "providerID": format!("aws:///us-east-1b/i-{name}"),
            "conditions": conditions
        }
    }))
    .unwrap()
}

fn ready_node(name: &str) -> Node {
    serde_json::from_value(json!({
        "metadata": {"name": name, "uid": format!("{name}-uid"), "resourceVersion": "2"},
        "spec": {"providerID": format!("aws:///us-east-1b/i-{name}")},
        "status": {"conditions": [{"type": "Ready", "status": "True"}]}
    }))
    .unwrap()
}

fn pod(name: &str, owner_kind: Option<&str>, phase: &str) -> Pod {
    let owners = owner_kind.map_or_else(Vec::new, |kind| {
        vec![json!({
            "apiVersion": "apps/v1",
            "kind": kind,
            "name": "owner",
            "uid": "owner-uid",
            "controller": true
        })]
    });
    serde_json::from_value(json!({
        "metadata": {"namespace": "default", "name": name, "ownerReferences": owners},
        "spec": {"nodeName": "node-spot", "containers": [{"name": "c"}]},
        "status": {"phase": phase}
    }))
    .unwrap()
}

struct MockCluster {
    ni: NodeInstance,
    replacement: Option<NodeInstance>,
    pods: Vec<Pod>,
    node_reply: Node,
    node_patch: Option<Value>,
    deleted: bool,
}

impl MockCluster {
    fn handle(&mut self, method: Method, path: &str, body: Value) -> Result<Value, StatusCode> {
        match (method, path) {
            (Method::GET, "/apis/kaptain.sh/v1alpha1/nodeinstances/worker-spot") => {
                Ok(json!(self.ni))
            }
            (Method::GET, "/apis/kaptain.sh/v1alpha1/nodeinstances/workers-rep1") => self
                .replacement
                .as_ref()
                .map(|rep| json!(rep))
                .ok_or(StatusCode::NOT_FOUND),
            (Method::GET, "/api/v1/nodes/node-rep1") => Ok(json!(ready_node("node-rep1"))),
            (Method::GET, "/api/v1/pods") => {
                Ok(json!({"apiVersion": "v1", "kind": "PodList", "items": self.pods}))
            }
            (Method::PATCH, "/api/v1/nodes/node-spot") => {
                self.node_patch = Some(body);
                Ok(json!(self.node_reply))
            }
            (Method::PATCH, "/apis/kaptain.sh/v1alpha1/nodeinstances/worker-spot") => {
                if let Some(value) =
                    body["metadata"]["annotations"][REPLACEMENTS_ANNOTATION].as_str()
                {
                    self.ni
                        .annotations_mut()
                        .insert(REPLACEMENTS_ANNOTATION.into(), value.to_owned());
                }
                Ok(json!(self.ni))
            }
            (Method::DELETE, "/apis/kaptain.sh/v1alpha1/nodeinstances/worker-spot") => {
                self.deleted = true;
                Ok(json!({"kind": "Status", "status": "Success"}))
            }
            other => panic!("unexpected request {other:?}"),
        }
    }
}

fn make_controller(
    strategy: InterruptionStrategy,
    state: Arc<StdMutex<MockCluster>>,
    scheduler: StubScheduler,
) -> (
    Controller<RecordingCatalog, StubScheduler>,
    Arc<RecordingCatalog>,
) {
    let instances = vec![state.lock().unwrap().ni.clone()];
    let service = tower::service_fn(move |request: http::Request<Body>| {
        let state = state.clone();
        async move {
            let (parts, body) = request.into_parts();
            let data = body.collect_bytes().await.unwrap();
            let input = if data.is_empty() {
                Value::Null
            } else {
                serde_json::from_slice(&data).unwrap()
            };
            let (status, value) =
                match state
                    .lock()
                    .unwrap()
                    .handle(parts.method, parts.uri.path(), input)
                {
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
        strategy,
        catalog: catalog.clone(),
        scheduler: Mutex::new(scheduler),
        activity: Activity::default(),
        instances: synced(instances),
        pools: synced([]),
        node_api: Api::all(client.clone()),
        instance_api: Api::all(client.clone()),
        pod_api: Api::all(client),
    };
    (controller, catalog)
}

#[tokio::test]
async fn ignores_unannotated_invalid_unmanaged_and_deleting_nodes() {
    let now: Timestamp = "2026-12-28T03:00:00Z".parse().unwrap();
    let (mut deleting_ni, mut node) = spot_pair();
    deleting_ni.metadata.deletion_timestamp = Some(Time(now));
    let state = Arc::new(StdMutex::new(MockCluster {
        ni: deleting_ni,
        replacement: None,
        pods: Vec::new(),
        node_reply: node.clone(),
        node_patch: None,
        deleted: false,
    }));

    let (c, catalog) = make_controller(
        InterruptionStrategy::Drain,
        state.clone(),
        StubScheduler::new(None, true),
    );
    assert_eq!(
        c.reconcile_at(&node, now).await.unwrap(),
        Action::await_change()
    );
    assert_eq!(
        catalog.recorded(),
        vec![("m5.large".into(), "us-east-1a".into(), CapacityType::Spot)]
    );
    assert!(!state.lock().unwrap().deleted);

    node.annotations_mut()
        .insert(INTERRUPTION_ANNOTATION.into(), "{bad-json".into());
    assert_eq!(
        c.reconcile_at(&node, now).await.unwrap(),
        Action::await_change()
    );

    let (_, mut unmanaged) = spot_pair();
    unmanaged.spec.as_mut().unwrap().provider_id = Some("aws:///us-east-1a/i-external".into());
    assert_eq!(
        c.reconcile_at(&unmanaged, now).await.unwrap(),
        Action::await_change()
    );

    unmanaged.annotations_mut().remove(INTERRUPTION_ANNOTATION);
    assert!(!Controller::<RecordingCatalog, StubScheduler>::should_enqueue(&unmanaged));
}

#[tokio::test]
async fn drain_strategy_records_shortage_and_deletes_without_simulating() {
    let now: Timestamp = "2026-12-28T03:00:00Z".parse().unwrap();
    let (ni, node) = spot_pair();
    let state = Arc::new(StdMutex::new(MockCluster {
        ni,
        replacement: None,
        pods: Vec::new(),
        node_reply: node.clone(),
        node_patch: None,
        deleted: false,
    }));
    let scheduler = StubScheduler::new(Some(vec![replacement_instance("rep-1", None, None)]), true);
    let simulated = scheduler.simulated_pods.clone();

    let (c, catalog) = make_controller(InterruptionStrategy::Drain, state.clone(), scheduler);
    assert_eq!(
        c.reconcile_at(&node, now).await.unwrap(),
        Action::await_change()
    );
    assert!(simulated.lock().unwrap().is_empty());
    assert_eq!(
        catalog.recorded(),
        vec![("m5.large".into(), "us-east-1a".into(), CapacityType::Spot)]
    );
    assert!(state.lock().unwrap().deleted);
    assert!(state.lock().unwrap().node_patch.is_none());
    assert!(c.activity.draining().contains("node-spot"));
}

#[tokio::test]
async fn replace_before_drain_cordons_launches_waits_for_ready_and_survives_restart() {
    let start: Timestamp = "2026-12-28T03:00:00Z".parse().unwrap();
    let (ni, node) = spot_pair();
    let state = Arc::new(StdMutex::new(MockCluster {
        ni,
        replacement: Some(replacement_instance("workers-rep1", None, None)),
        pods: vec![
            pod("app-1", Some("ReplicaSet"), "Running"),
            pod("daemon-1", Some("DaemonSet"), "Running"),
            pod("done-1", Some("Job"), "Succeeded"),
            pod("standalone-1", None, "Running"),
        ],
        node_reply: node.clone(),
        node_patch: None,
        deleted: false,
    }));
    let scheduler = StubScheduler::new(
        Some(vec![replacement_instance("workers-rep1", None, None)]),
        true,
    );
    let simulated = scheduler.simulated_pods.clone();
    let submitted = scheduler.submitted.clone();

    let (c, _) = make_controller(
        InterruptionStrategy::ReplaceBeforeDrain,
        state.clone(),
        scheduler,
    );
    assert_eq!(
        c.reconcile_at(&node, start).await.unwrap(),
        Action::requeue(RECHECK_INTERVAL)
    );
    {
        let s = state.lock().unwrap();
        let patch = s.node_patch.as_ref().unwrap();
        assert_eq!(patch["spec"]["unschedulable"], json!(true));
        let taints = patch["spec"]["taints"].as_array().unwrap();
        assert!(taints.iter().any(|t| t["key"] == "dedicated"));
        assert!(taints.iter().any(|t| t["key"] == "kaptain.sh/disrupting"));
        assert_eq!(
            s.ni.annotations()
                .get(REPLACEMENTS_ANNOTATION)
                .map(String::as_str),
            Some("workers-rep1")
        );
        assert!(!s.deleted);
    }
    assert_eq!(*simulated.lock().unwrap(), vec![vec!["app-1".to_owned()]]);
    assert_eq!(
        *submitted.lock().unwrap(),
        vec![vec!["workers-rep1".to_owned()]]
    );

    // Simulate a controller restart continuing from the persisted replacement annotation.
    let cordoned_node = cordoned(node);
    let restarted_scheduler = StubScheduler::new(None, false);
    let restarted_simulated = restarted_scheduler.simulated_pods.clone();
    let (restarted, _) = make_controller(
        InterruptionStrategy::ReplaceBeforeDrain,
        state.clone(),
        restarted_scheduler,
    );

    let mid: Timestamp = "2026-12-28T03:00:30Z".parse().unwrap();
    assert_eq!(
        restarted.reconcile_at(&cordoned_node, mid).await.unwrap(),
        Action::requeue(RECHECK_INTERVAL)
    );
    assert!(restarted_simulated.lock().unwrap().is_empty());
    assert!(!state.lock().unwrap().deleted);

    state.lock().unwrap().replacement = Some(replacement_instance(
        "workers-rep1",
        Some("node-rep1"),
        Some(READY),
    ));
    assert_eq!(
        restarted.reconcile_at(&cordoned_node, mid).await.unwrap(),
        Action::await_change()
    );
    assert!(state.lock().unwrap().deleted);
}

#[tokio::test]
async fn replace_before_drain_falls_back_to_drain_on_deadline_or_unusable_replacements() {
    let cases = [
        (
            "deadline-fallback",
            "2026-12-28T03:01:30Z",
            Some("workers-rep1"),
            None,
            None,
            false,
        ),
        (
            "tracked-replacement-failed",
            "2026-12-28T03:00:30Z",
            Some("workers-rep1"),
            Some(replacement_instance("workers-rep1", None, Some(FAILED))),
            None,
            false,
        ),
        (
            "simulation-unavailable",
            "2026-12-28T03:00:30Z",
            None,
            None,
            None,
            true,
        ),
        (
            "existing-capacity-sufficient",
            "2026-12-28T03:00:30Z",
            None,
            None,
            Some(Vec::new()),
            true,
        ),
        (
            "submission-rejected",
            "2026-12-28T03:00:30Z",
            None,
            None,
            Some(vec![replacement_instance("workers-rep1", None, None)]),
            false,
        ),
    ];

    for (name, now, tracked, tracked_rep, plan, submit_ok) in cases {
        let (mut ni, node) = spot_pair();
        if let Some(tracked) = tracked {
            ni.annotations_mut()
                .insert(REPLACEMENTS_ANNOTATION.into(), tracked.into());
        }
        let node = cordoned(node);
        let state = Arc::new(StdMutex::new(MockCluster {
            ni,
            replacement: tracked_rep,
            pods: vec![pod("app-1", Some("ReplicaSet"), "Running")],
            node_reply: node.clone(),
            node_patch: None,
            deleted: false,
        }));
        let (c, _) = make_controller(
            InterruptionStrategy::ReplaceBeforeDrain,
            state.clone(),
            StubScheduler::new(plan, submit_ok),
        );
        let now: Timestamp = now.parse().unwrap();
        assert_eq!(
            c.reconcile_at(&node, now).await.unwrap(),
            Action::await_change(),
            "{name}"
        );
        assert!(state.lock().unwrap().deleted, "{name}");
    }
}
