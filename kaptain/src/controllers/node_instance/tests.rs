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

use kaptain_api::v1alpha1::NodeInstance;
use kaptain_api::v1alpha1::node_pool::{Requirement, RequirementOperator};
use kube::client::Body;
use kube::runtime::events::Recorder;
use kube::{Api, Client, ResourceExt};
use serde_json::{Value, json};

use super::launch::{can_replay, retry_choice};
use super::{ATTEMPT, Cleanup, FINALIZER, cleanup_target, status};
use crate::controllers::conditions::{FAILED, STATUS_FALSE, has_condition};
use crate::labels::{LABEL_CAPACITY_TYPE, LABEL_ZONE};
use crate::model::instance_type::CapacityType::{OnDemand, Spot};
use crate::providers::aws::instance::LaunchFailure::{Capacity, Throttled, Unknown};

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
    status::delete_failed(&Api::all(client), &events, &ni)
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
