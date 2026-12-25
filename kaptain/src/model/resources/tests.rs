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

use super::*;

#[test]
fn normalized_cpu_rounds_down_after_scaling() {
    let (cpu, ratio) = normalized_cpu(2000, 1.001, 1.0).unwrap();
    assert_eq!((cpu, ratio.to_plain_string()), (2002, "1.001".into()));
    assert_eq!(normalized_cpu(1000, 1.0, 1.5).unwrap().0, 666);
    assert_eq!(normalized_cpu(3000, 1.0, 3.0).unwrap().0, 1000);
    assert_eq!(normalized_cpu(1000, f64::MAX, 1.0), None);
    assert_eq!(normalized_cpu(1000, 1.0, 0.0), None);
}

#[test]
fn requests_include_running_sidecars_and_apply_overhead_after_pod_overrides() {
    let mut spec: PodSpec = serde_saphyr::from_str(
        r#"
initContainers:
- name: setup
  resources: {requests: {cpu: "2"}}
- name: sidecar
  restartPolicy: Always
  resources: {requests: {cpu: 250m, memory: 256Mi}}
- name: load
  resources: {requests: {cpu: "1", memory: 1Gi}}
containers:
- name: app
  resources: {requests: {cpu: 500m, ephemeral-storage: 1Gi}, limits: {cpu: "4"}}
- name: helper
  resources: {requests: {cpu: 500m, ephemeral-storage: 512Mi}}
overhead: {cpu: 50m, memory: 64Mi}
"#,
    )
    .unwrap();
    let override_cpu = serde_saphyr::from_str("requests: {cpu: '3'}").unwrap();
    for (resources, expected) in [(None, 2050), (Some(override_cpu), 3050)] {
        spec.resources = resources;
        assert_eq!(
            Requests::from_pod(&spec).unwrap().0,
            [
                (RESOURCE_CPU, expected),
                (RESOURCE_EPHEMERAL_STORAGE, 1536 << 20),
                (RESOURCE_MEMORY, 1344 << 20),
                (RESOURCE_PODS, 1),
            ]
        );
    }
}

#[test]
fn invalid_requests_keep_the_resource_and_cause() {
    let error = |cpu: &str| {
        let spec = PodSpec {
            overhead: Some([(RESOURCE_CPU.into(), Quantity(cpu.into()))].into()),
            ..Default::default()
        };
        Requests::from_pod(&spec).unwrap_err()
    };
    assert!(
        matches!(error("bad"), ResourceError::InvalidQuantity { resource, .. } if resource == RESOURCE_CPU)
    );
    assert!(matches!(error("-1"), ResourceError::Negative(_)));
    assert!(matches!(error("1e2147483647"), ResourceError::Overflow(_)));
}
