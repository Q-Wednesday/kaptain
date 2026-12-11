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

fn template() -> AWSNodeTemplate {
    let mut template: AWSNodeTemplate = serde_saphyr::from_str(include_str!(
        "../../../../config/samples/awsnodetemplate.yaml"
    ))
    .unwrap();
    template.metadata.generation = Some(4);
    template
}

fn now(second: i64) -> Time {
    Time(k8s_openapi::jiff::Timestamp::from_second(second).unwrap())
}

fn subnets() -> Vec<ResolvedSubnet> {
    vec![ResolvedSubnet {
        id: "subnet-aaaa".to_owned(),
        zone: "us-east-1a".to_owned(),
    }]
}

fn condition<'a>(status: &'a AWSNodeTemplateStatus, kind: &str) -> &'a Condition {
    status
        .conditions
        .iter()
        .find(|condition| condition.type_ == kind)
        .unwrap()
}

#[test]
fn resolution_is_stable_and_new_generations_do_not_reuse_ready() {
    let mut template = template();
    let mut status = subnet_status(&template, Ok(subnets()), now(1));
    assert_eq!(status.subnets, subnets());
    assert_eq!(condition(&status, "SubnetsReady").status, "True");
    assert_eq!(condition(&status, "Ready").status, "Unknown");
    template.status = Some(status.clone());
    assert_eq!(subnet_status(&template, Ok(subnets()), now(2)), status);

    set_condition(
        &mut status.conditions,
        "Ready",
        "True",
        "Resolved",
        String::new(),
        4,
        &now(1),
    );
    template.status = Some(status);
    template.metadata.generation = Some(5);
    let newer = subnet_status(&template, Ok(subnets()), now(3));
    for condition in &newer.conditions {
        assert_eq!(condition.observed_generation, Some(5));
    }
    assert_eq!(condition(&newer, "Ready").status, "Unknown");
    assert_eq!(condition(&newer, "Ready").last_transition_time, now(3));
    assert_eq!(
        condition(&newer, "SubnetsReady").last_transition_time,
        now(1)
    );
    assert_eq!(newer.conditions.len(), 2);
}

#[test]
fn a_new_spec_with_no_matches_clears_candidates_and_reports_the_failed_generation() {
    let mut template = template();
    template.status = Some(subnet_status(&template, Ok(subnets()), now(1)));
    template.metadata.generation = Some(5);
    let status = subnet_status(&template, Ok(Vec::new()), now(2));
    assert!(status.subnets.is_empty());
    let subnets = condition(&status, "SubnetsReady");
    assert_eq!(subnets.status, "False");
    assert_eq!(subnets.reason, "SubnetsNotFound");
    assert_eq!(subnets.observed_generation, Some(5));
    assert_eq!(subnets.last_transition_time, now(2));
    assert_eq!(condition(&status, "Ready").status, "False");
    assert_eq!(condition(&status, "Ready").observed_generation, Some(5));
}

#[test]
fn failed_lookup_invalidates_candidates_until_a_later_success() {
    let mut template = template();
    template.status = Some(subnet_status(&template, Ok(subnets()), now(1)));
    let status = subnet_status(
        &template,
        Err(SubnetResolutionError::InvalidResponse(
            "an Availability Zone",
        )),
        now(2),
    );
    assert!(status.subnets.is_empty());
    assert_eq!(condition(&status, "SubnetsReady").status, "Unknown");
    assert_eq!(condition(&status, "Ready").status, "Unknown");
    template.status = Some(status);
    let recovered = subnet_status(&template, Ok(subnets()), now(3));
    assert_eq!(recovered.subnets, subnets());
    assert_eq!(condition(&recovered, "SubnetsReady").status, "True");
    assert_eq!(
        condition(&recovered, "SubnetsReady").last_transition_time,
        now(3)
    );
}
