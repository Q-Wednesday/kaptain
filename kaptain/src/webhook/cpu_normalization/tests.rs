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

use serde_json::{Value, json};

use super::*;

fn review(ratio: &str, cpu: &str) -> Value {
    let node = json!({
        "apiVersion":"v1", "kind":"Node",
        "metadata":{
            "name":"worker", "labels":{LABEL_REGISTERED:"true"},
            "annotations":{CPU_NORMALIZATION_RATIO:ratio, "example.com/other":"unchanged"}
        },
        "status":{
            "capacity":{"cpu":"2","pods":"29"},
            "allocatable":{"cpu":cpu,"memory":"7Gi","pods":"29"}
        }
    });
    json!({
        "apiVersion":"admission.k8s.io/v1", "kind":"AdmissionReview",
        "request":{
            "uid":"test-id", "operation":"UPDATE", "name":"worker",
            "kind":{"group":"","version":"v1","kind":"Node"},
            "resource":{"group":"","version":"v1","resource":"nodes"},
            "subResource":"status", "userInfo":{"username":"system:node:worker"},
            "object":node, "oldObject":node
        }
    })
}

fn response(body: &Value) -> AdmissionResponse {
    let result = admit(serde_json::from_value(body.clone()).unwrap());
    assert_eq!(result.uid, "test-id");
    result
}

fn apply(body: &mut Value) {
    let result = response(body);
    assert!(result.allowed);
    let patch: Patch = serde_json::from_slice(&result.patch.unwrap()).unwrap();
    json_patch::patch(&mut body["request"]["object"], &patch).unwrap();
}

#[test]
fn first_report_records_raw_cpu_and_only_scales_allocatable() {
    for (ratio, raw, expected) in [
        ("1.2", "1930m", "2316m"),
        ("0.85", "1930m", "1640m"),
        ("1", "1930m", "1930m"),
        ("1.001", "2", "2002m"),
        ("0.333333333333333333333333333334", "3000m", "1000m"),
        ("0.666666666666666666666666666667", "1000m", "666m"),
    ] {
        let mut body = review(ratio, raw);
        let mut want = body["request"]["object"].clone();
        want["metadata"]["annotations"][ORIGINAL_CPU] =
            json!(if raw == "2" { "2000m" } else { raw });
        want["status"]["allocatable"]["cpu"] = json!(expected);
        apply(&mut body);
        assert_eq!(body["request"]["object"], want);
        assert!(response(&body).patch.is_none());
    }
}

#[test]
fn heartbeats_repeated_raw_reports_and_new_reservations_do_not_compound() {
    let mut body = review("1.25", "1930m");
    apply(&mut body);
    let initial = body["request"]["object"].clone();
    assert_eq!(initial["status"]["allocatable"]["cpu"], "2412m");
    body["request"]["oldObject"] = initial.clone();
    assert!(response(&body).patch.is_none());
    body["request"]["object"]["status"]["allocatable"]["cpu"] = json!("1930m");
    apply(&mut body);
    assert_eq!(body["request"]["object"], initial);

    body["request"]["object"]["status"]["allocatable"]["cpu"] = json!("1800m");
    apply(&mut body);
    let node = &body["request"]["object"];
    assert_eq!(node["status"]["allocatable"]["cpu"], "2250m");
    assert_eq!(node["metadata"]["annotations"][ORIGINAL_CPU], "1800m");
    assert!(response(&body).patch.is_none());
}

#[test]
fn zero_allocatable_cpu_and_recovery_are_published() {
    let mut body = review("0.8", "1800m");
    apply(&mut body);
    for (raw, expected) in [("0", "0"), ("1800m", "1440m")] {
        body["request"]["oldObject"] = body["request"]["object"].clone();
        body["request"]["object"]["status"]["allocatable"]["cpu"] = json!(raw);
        apply(&mut body);
        let node = &body["request"]["object"];
        assert_eq!(node["status"]["allocatable"]["cpu"], expected);
        assert_eq!(
            node["metadata"]["annotations"][ORIGINAL_CPU],
            if raw == "0" { "0m" } else { raw }
        );
        assert!(response(&body).patch.is_none());
    }
}

#[test]
fn restores_missing_annotation_from_the_persisted_node() {
    let mut body = review("1.2", "1930m");
    apply(&mut body);
    let initial = body["request"]["object"].clone();
    body["request"]["oldObject"] = initial.clone();
    body["request"]["object"]["metadata"]["annotations"]
        .as_object_mut()
        .unwrap()
        .remove(ORIGINAL_CPU);
    apply(&mut body);
    assert_eq!(body["request"]["object"], initial);
}

#[test]
fn skips_unmanaged_nodes_and_unrelated_writes() {
    for (path, value) in [
        ("/request/resource/resource", json!("pods")),
        ("/request/resource/group", json!("other")),
        ("/request/operation", json!("CREATE")),
        ("/request/subResource", json!("")),
        ("/request/userInfo/username", json!("system:node:another")),
        ("/request/oldObject/metadata/labels", json!({})),
        ("/request/oldObject/metadata/annotations", json!({})),
        ("/request/object/status/allocatable", json!({})),
    ] {
        let mut body = review("1.2", "1930m");
        *body.pointer_mut(path).unwrap() = value;
        let result = response(&body);
        assert!(result.allowed && result.patch.is_none(), "{path}");
    }
}

#[test]
fn rejects_invalid_scaling_on_managed_nodes() {
    for ratio in ["0", "-1", "NaN", "1e9", "1.2.3", "99999999999999999"] {
        let result = response(&review(ratio, "1930m"));
        assert!(!result.allowed && result.patch.is_none(), "{ratio}");
    }
    let mut body = review("1.2", "1930m");
    body["request"]["object"]["metadata"]["annotations"][CPU_NORMALIZATION_RATIO] = json!("2");
    assert!(!response(&body).allowed);
    let mut body = review("1.2", "1930m");
    body["request"]["oldObject"]["metadata"]["annotations"][ORIGINAL_CPU] = json!("bad");
    assert!(!response(&body).allowed);
}
