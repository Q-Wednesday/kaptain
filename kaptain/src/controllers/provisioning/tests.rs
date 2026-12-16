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

use std::pin::pin;
use std::time::Duration;

use futures_util::{StreamExt, stream};
use k8s_openapi::api::core::v1::Pod;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::{OwnerReference, Time};
use k8s_openapi::jiff::Timestamp;
use kaptain_api::v1alpha1::NodeInstance;
use kaptain_api::v1alpha1::node_instance::PowerState;
use kube::runtime::reflector::ObjectRef;
use kube::runtime::watcher::Event;
use kube::runtime::{reflector, watcher};
use tokio::sync::mpsc;
use tokio::time::{Instant, interval};

use super::{batcher, nomination, pod};
use crate::controllers::conditions::{
    FAILED, INITIALIZED, STATUS_FALSE, STATUS_TRUE, set_condition,
};
use crate::runtime::SharedStore;

fn unschedulable(name: &str) -> Pod {
    let mut pod: Pod = serde_saphyr::from_str(
        r#"
metadata:
  namespace: default
spec:
  containers: []
status:
  phase: Pending
  conditions:
    - type: PodScheduled
      status: "False"
      reason: Unschedulable
"#,
    )
    .unwrap();
    pod.metadata.name = Some(name.into());
    pod
}

#[test]
fn only_current_unschedulable_pods_survive_batching() {
    let (store, mut writer) = reflector::store();
    let mut batch = Vec::new();
    for name in [
        "pending",
        "bound",
        "deleted",
        "gated",
        "nominated",
        "daemon",
        "mirror",
        "new",
    ] {
        let mut pod = unschedulable(name);
        batch.push(ObjectRef::from_obj(&pod));
        match name {
            "bound" => pod.spec.as_mut().unwrap().node_name = Some("node".into()),
            "deleted" => continue,
            "gated" => pod.spec.as_mut().unwrap().scheduling_gates = Some(vec![Default::default()]),
            "nominated" => pod.status.as_mut().unwrap().nominated_node_name = Some("node".into()),
            "daemon" => {
                pod.metadata.owner_references = Some(vec![OwnerReference {
                    controller: Some(true),
                    kind: "DaemonSet".into(),
                    ..Default::default()
                }])
            }
            "mirror" => {
                pod.metadata.annotations =
                    Some([("kubernetes.io/config.mirror".into(), "hash".into())].into())
            }
            "new" => pod.status.as_mut().unwrap().conditions = None,
            _ => {}
        }
        writer.apply_watcher_event(&Event::Apply(pod));
    }
    let pods: Vec<_> = batch
        .iter()
        .filter_map(|key| pod::pending(&store, key))
        .collect();
    assert_eq!(pods.len(), 1);
    assert_eq!(pods[0].metadata.name.as_deref(), Some("pending"));
}

async fn collect_batch(keys: impl IntoIterator<Item = ObjectRef<Pod>>) -> (usize, Duration) {
    let (tx, mut rx) = mpsc::channel(super::TRIGGER_BUFFER);
    let start = Instant::now();
    let send = async {
        let mut arrivals = interval(Duration::from_millis(500));
        for key in keys {
            arrivals.tick().await;
            tx.send(key).await.unwrap();
        }
    };
    let (batch, ()) = tokio::join!(batcher::next(&mut rx), send);
    (batch.unwrap().len(), start.elapsed())
}

#[tokio::test(start_paused = true)]
async fn only_new_namespaced_names_extend_the_idle_window() {
    let keys = ["default", "ci", "ci"].map(|ns| ObjectRef::new("worker").within(ns));
    let batch = collect_batch(keys).await;
    assert_eq!(batch, (2, Duration::from_millis(1500)));
}

#[tokio::test(start_paused = true)]
async fn continuous_arrivals_cannot_starve_a_batch() {
    let batch = collect_batch((0..20).map(|n| ObjectRef::new(&n.to_string()).within("ci"))).await;
    assert_eq!(batch, (20, Duration::from_secs(10)));
}

fn in_flight(names: &str) -> NodeInstance {
    let mut instance: NodeInstance = serde_saphyr::from_str(
        r#"
metadata:
  name: worker
  generation: 1
spec:
  templateRef: {kind: AWSNodeTemplate, name: default}
  requirements: []
"#,
    )
    .unwrap();
    instance.metadata.creation_timestamp = Some(Time(Timestamp::UNIX_EPOCH));
    instance.metadata.annotations =
        Some([("kaptain.sh/nominated-pods".into(), names.into())].into());
    instance
}

#[tokio::test]
async fn pod_watch_recovery_discards_stale_triggers() {
    let pod = unschedulable("job");
    let key = ObjectRef::from_obj(&pod);
    let (store, writer) = reflector::store();
    let (pods, observe) = SharedStore::track(store);
    let events = stream::iter([
        Ok(Event::Init),
        Ok(Event::InitApply(pod)),
        Ok(Event::InitDone),
        Err(watcher::Error::NoResourceVersion),
        Ok(Event::Init),
        Ok(Event::InitDone),
    ]);
    let mut watch = pin!(reflector(writer, events).inspect(observe));
    for _ in 0..3 {
        watch.next().await.unwrap().unwrap();
    }
    assert!(pod::pending(pods.ready().await.unwrap(), &key).is_some());
    assert!(watch.next().await.unwrap().is_err());
    assert!(pods.ready().await.is_err());
    watch.next().await.unwrap().unwrap();
    assert!(pods.ready().await.is_err());
    watch.next().await.unwrap().unwrap();
    assert!(pod::pending(pods.ready().await.unwrap(), &key).is_none());
}

#[test]
fn each_batch_uses_current_nonconflicting_nominations() {
    let (pods, mut writer) = reflector::store();
    let mut keys = Vec::new();
    for (ns, name) in [("default", "job-1"), ("ci", "job-2"), ("ci", "job-1")] {
        let mut pod = unschedulable(name);
        pod.metadata.namespace = Some(ns.into());
        keys.push(ObjectRef::from_obj(&pod));
        writer.apply_watcher_event(&Event::Apply(pod));
    }
    let (instances, mut writer) = reflector::store();
    let select = || nomination::select(&pods, &instances, keys.clone(), Timestamp::UNIX_EPOCH);
    let mut node = in_flight("default/job-1,ci/job-2,ci/job-2");
    writer.apply_watcher_event(&Event::Init);
    writer.apply_watcher_event(&Event::InitApply(node.clone()));
    writer.apply_watcher_event(&Event::InitDone);
    let batch = select();
    assert_eq!(batch.pending.len(), 1);
    assert_eq!(ObjectRef::from_obj(&*batch.pending[0]), keys[2]);
    assert_eq!(batch.nominated.len(), 2);

    node.metadata.name = Some("other".into());
    writer.apply_watcher_event(&Event::Apply(node.clone()));
    assert_eq!(select().pending.len(), 3);
    writer.apply_watcher_event(&Event::Delete(node));
    assert_eq!(select().nominated.len(), 2);
    writer.apply_watcher_event(&Event::Init);
    writer.apply_watcher_event(&Event::InitDone);
    assert_eq!(select().pending.len(), 3);
}

#[test]
fn uncertain_status_keeps_the_nomination_until_confirmed_or_expired() {
    let (pods, mut writer) = reflector::store();
    let pod = unschedulable("job");
    let key = ObjectRef::from_obj(&pod);
    writer.apply_watcher_event(&Event::Apply(pod));
    let (instances, mut writer) = reflector::store();
    let mut node = in_flight("default/job");
    let mut nominated = |node: &NodeInstance, elapsed| {
        let now = Timestamp::from_second(elapsed).unwrap();
        writer.apply_watcher_event(&Event::Apply(node.clone()));
        nomination::select(&pods, &instances, vec![key.clone()], now)
            .nominated
            .len()
    };
    assert_eq!(nominated(&node, 0), 1);
    node.status.get_or_insert_default().power_state = Some(PowerState::Unknown);
    assert_eq!(nominated(&node, 10), 1);
    for (condition, status, generation, count) in [
        ("Launched", STATUS_FALSE, Some(1), 1),
        ("Registered", STATUS_FALSE, Some(1), 1),
        (FAILED, STATUS_TRUE, None, 1),
        (FAILED, STATUS_TRUE, Some(0), 1),
        (FAILED, STATUS_TRUE, Some(1), 0),
        (INITIALIZED, STATUS_TRUE, Some(1), 0),
    ] {
        let conditions = &mut node.status.as_mut().unwrap().conditions;
        conditions.clear();
        set_condition(
            conditions,
            condition,
            status,
            condition,
            String::new(),
            1,
            &Time(Timestamp::UNIX_EPOCH),
        );
        conditions[0].observed_generation = generation;
        assert_eq!(nominated(&node, 20), count);
    }
    node.status = None;
    assert_eq!(nominated(&node, 900), 0);
}
