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
        "../../../../../config/samples/awsnodetemplate.yaml"
    ))
    .unwrap();
    template.metadata.generation = Some(4);
    template
}

fn now(second: i64) -> Time {
    Time(k8s_openapi::jiff::Timestamp::from_second(second).unwrap())
}

fn subnets() -> Vec<Subnet> {
    vec![Subnet {
        id: "subnet-aaaa".to_owned(),
        zone: "us-east-1a".to_owned(),
    }]
}

fn security_groups() -> Vec<SecurityGroup> {
    vec![SecurityGroup {
        id: "sg-aaaa".to_owned(),
        name: "workers".to_owned(),
    }]
}

fn resolved_status(template: &AWSNodeTemplate, now: Time) -> AWSNodeTemplateStatus {
    template_status(
        template,
        Ok(subnets()),
        Ok(security_groups()),
        Ok("workers".into()),
        now,
    )
}

fn condition<'a>(status: &'a AWSNodeTemplateStatus, kind: &str) -> &'a Condition {
    let mut matches = status.conditions.iter().filter(|c| c.type_ == kind);
    let condition = matches
        .next()
        .unwrap_or_else(|| panic!("missing condition {kind}"));
    assert!(matches.next().is_none(), "duplicate condition {kind}");
    condition
}

#[test]
fn resolution_is_stable_and_new_generations_do_not_reuse_ready() {
    let mut template = template();
    let mut status = resolved_status(&template, now(1));
    assert_eq!(status.subnets, subnets());
    assert_eq!(status.security_groups, security_groups());
    assert_eq!(status.instance_profile.as_deref(), Some("workers"));
    assert_eq!(condition(&status, "SubnetsReady").status, "True");
    assert_eq!(condition(&status, "SecurityGroupsReady").status, "True");
    assert_eq!(condition(&status, "Ready").status, "Unknown");
    template.status = Some(status.clone());
    assert_eq!(resolved_status(&template, now(2)), status);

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
    let newer = resolved_status(&template, now(3));
    for kind in [
        "Ready",
        "SubnetsReady",
        "SecurityGroupsReady",
        "InstanceProfileReady",
    ] {
        assert_eq!(condition(&newer, kind).observed_generation, Some(5));
    }
    assert_eq!(condition(&newer, "Ready").status, "Unknown");
    assert_eq!(condition(&newer, "Ready").last_transition_time, now(3));
    assert_eq!(
        condition(&newer, "SubnetsReady").last_transition_time,
        now(1)
    );
}

#[test]
fn gc_waits_for_current_status_and_preserves_the_published_profile() {
    let mut template = template();
    template.metadata.uid = Some("uid".into());
    template.status = Some(resolved_status(&template, now(1)));
    let (_, published, reserved) = protected_profiles(&template).unwrap();
    assert_eq!(published, "workers");
    assert_eq!(reserved, profile_name("uid", 4));

    template.metadata.generation = Some(5);
    assert_eq!(protected_profiles(&template), None);
    template.status = Some(resolved_status(&template, now(2)));
    template.metadata.deletion_timestamp = Some(now(3));
    assert_eq!(protected_profiles(&template), None);
}

#[test]
fn a_role_rollback_reserves_a_new_profile_name_across_retries() {
    // A (g4) is eligible for GC once B (g5) is published. A (g6) needs a fresh name.
    let retired = profile_name("uid", 4);
    let rollback = profile_name("uid", 6);
    assert_ne!(rollback, retired);
    assert_eq!(profile_name("uid", 6), rollback);
}

#[test]
fn unmatched_subnets_do_not_clear_security_groups() {
    let mut template = template();
    template.status = Some(resolved_status(&template, now(1)));
    let status = template_status(
        &template,
        Ok(Vec::new()),
        Ok(security_groups()),
        Ok("workers".into()),
        now(2),
    );

    assert!(status.subnets.is_empty());
    assert_eq!(status.security_groups, security_groups());
    assert_eq!(condition(&status, "SubnetsReady").reason, "SubnetsNotFound");
    assert_eq!(condition(&status, "Ready").status, "False");
}

#[test]
fn failed_lookup_invalidates_candidates_until_a_later_success() {
    let mut template = template();
    template.status = Some(resolved_status(&template, now(1)));
    let status = template_status(
        &template,
        Err(SubnetResolutionError::InvalidResponse(
            "an Availability Zone",
        )),
        Ok(security_groups()),
        Ok("workers".into()),
        now(2),
    );
    assert!(status.subnets.is_empty());
    assert_eq!(condition(&status, "SubnetsReady").status, "Unknown");
    assert_eq!(condition(&status, "Ready").status, "Unknown");
    template.status = Some(status);
    let recovered = resolved_status(&template, now(3));
    assert_eq!(recovered.subnets, subnets());
    assert_eq!(condition(&recovered, "SubnetsReady").status, "True");
    assert_eq!(
        condition(&recovered, "SubnetsReady").last_transition_time,
        now(3)
    );
}

#[test]
fn unmatched_security_groups_clear_candidates_and_recover_without_blocking_subnets() {
    let mut template = template();
    template.status = Some(resolved_status(&template, now(1)));
    template.metadata.generation = Some(5);
    let status = template_status(
        &template,
        Ok(subnets()),
        Ok(Vec::new()),
        Ok("workers".into()),
        now(2),
    );
    assert!(status.security_groups.is_empty());
    assert_eq!(status.subnets, subnets());
    let groups = condition(&status, "SecurityGroupsReady");
    assert_eq!(groups.status, "False");
    assert_eq!(groups.reason, "SecurityGroupsNotFound");
    assert_eq!(groups.observed_generation, Some(5));
    assert_eq!(groups.last_transition_time, now(2));
    let ready = condition(&status, "Ready");
    assert_eq!(ready.status, "False");
    assert_eq!(ready.observed_generation, Some(5));
    template.status = Some(status.clone());
    assert_eq!(
        template_status(
            &template,
            Ok(subnets()),
            Ok(Vec::new()),
            Ok("workers".into()),
            now(3)
        ),
        status
    );
    let recovered = resolved_status(&template, now(4));
    assert_eq!(recovered.security_groups, security_groups());
    assert_eq!(condition(&recovered, "SecurityGroupsReady").status, "True");
    assert_eq!(condition(&recovered, "Ready").status, "Unknown");
}

#[test]
fn profile_failure_clears_the_old_identity_but_preserves_network_results() {
    let mut template = template();
    template.status = Some(resolved_status(&template, now(1)));
    template.metadata.generation = Some(5);
    for (error, state, reason) in [
        (
            InstanceProfileError::RoleNotFound(template.spec.role.clone()),
            "False",
            "RoleNotFound",
        ),
        (
            InstanceProfileError::Unconfirmed("waiting for IAM"),
            "Unknown",
            "ResolutionFailed",
        ),
    ] {
        let status = template_status(
            &template,
            Ok(subnets()),
            Ok(security_groups()),
            Err(error),
            now(2),
        );
        assert!(status.instance_profile.is_none());
        assert_eq!(status.subnets, subnets());
        assert_eq!(status.security_groups, security_groups());
        let profile = condition(&status, "InstanceProfileReady");
        assert_eq!(profile.status, state);
        assert_eq!(profile.reason, reason);
        assert_eq!(profile.observed_generation, Some(5));
        assert_eq!(condition(&status, "Ready").status, state);
    }
}
