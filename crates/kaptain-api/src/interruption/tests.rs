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

use k8s_openapi::apimachinery::pkg::apis::meta::v1::Time;
use k8s_openapi::jiff::Timestamp;

use super::*;

#[test]
fn interruption_notice_round_trips_with_and_without_time() {
    let time: Timestamp = "2026-12-27T14:02:00Z".parse().unwrap();
    let notice = InterruptionNotice {
        kind: InterruptionKind::Terminate,
        time: Some(Time(time)),
    };
    let json = serde_json::to_string(&notice).unwrap();
    assert_eq!(
        json,
        r#"{"kind":"terminate","time":"2026-12-27T14:02:00Z"}"#
    );
    assert_eq!(
        serde_json::from_str::<InterruptionNotice>(&json).unwrap(),
        notice
    );

    let without_time = InterruptionNotice {
        kind: InterruptionKind::Terminate,
        time: None,
    };
    let json = serde_json::to_string(&without_time).unwrap();
    assert_eq!(json, r#"{"kind":"terminate"}"#);
    assert_eq!(
        serde_json::from_str::<InterruptionNotice>(&json).unwrap(),
        without_time
    );
}
