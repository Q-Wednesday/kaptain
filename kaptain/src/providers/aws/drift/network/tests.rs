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

use super::super::tests::instance;
use super::*;
use crate::providers::aws::drift_fixture;
use crate::providers::drift::DriftStatus::{Changed, Current, Unknown};
use crate::runtime::conditions::STATUS_UNKNOWN;

#[test]
fn subnet_membership_and_security_group_sets_use_resolved_ids() {
    let mut ni = instance();
    let (_, mut template) = drift_fixture(&mut ni);
    let status = template.status.as_mut().unwrap();
    status.subnets.insert(
        0,
        Subnet {
            id: "subnet-b".into(),
            zone: "b".into(),
        },
    );
    status.security_groups.push(SecurityGroup {
        id: "sg-b".into(),
        name: "new".into(),
    });
    assert!(matches!(
        check(&ni, &template),
        Changed(SECURITY_GROUPS_CHANGED, _)
    ));

    ni.annotations_mut()
        .insert(SECURITY_GROUP_IDS.into(), "sg-b, sg-a,sg-b".into());
    assert_eq!(check(&ni, &template), Current);
    template.status.as_mut().unwrap().subnets.pop();
    assert!(matches!(check(&ni, &template), Changed(SUBNET_CHANGED, _)));
}

#[test]
fn missing_instance_network_is_unknown_without_masking_confirmed_drift() {
    let mut ni = instance();
    let (_, template) = drift_fixture(&mut ni);
    ni.annotations_mut().remove(SECURITY_GROUP_IDS);
    assert!(matches!(
        check(&ni, &template),
        Unknown("SecurityGroupsUnresolved", _)
    ));
    ni.annotations_mut().remove(SUBNET_ID);
    assert!(matches!(
        check(&ni, &template),
        Unknown("SubnetUnresolved", _)
    ));
    ni.annotations_mut()
        .insert(SECURITY_GROUP_IDS.into(), "sg-other".into());
    assert!(matches!(
        check(&ni, &template),
        Changed(SECURITY_GROUPS_CHANGED, _)
    ));
}

#[test]
fn unresolved_network_preserves_a_confirmed_result_until_recovery() {
    let mut ni = instance();
    let (_, mut template) = drift_fixture(&mut ni);
    let resolved = template.clone();
    let status = template.status.as_mut().unwrap();
    let mut previous = status.conditions[0].clone();
    previous.type_ = DRIFTED.into();
    previous.reason = SUBNET_CHANGED.into();
    ni.status.as_mut().unwrap().conditions.push(previous);

    status.subnets.clear();
    status
        .conditions
        .iter_mut()
        .find(|c| c.type_ == SUBNETS_READY)
        .unwrap()
        .status = STATUS_UNKNOWN.into();
    assert!(matches!(check(&ni, &template), Changed(SUBNET_CHANGED, _)));
    assert_eq!(check(&ni, &resolved), Current);
    let mut partial = resolved.clone();
    partial.status.as_mut().unwrap().security_groups.clear();
    assert!(matches!(
        check(&ni, &partial),
        Unknown("SecurityGroupsUnresolved", _)
    ));

    ni.status.as_mut().unwrap().conditions[0].status = STATUS_FALSE.into();
    assert_eq!(check(&ni, &template), Current);
    template.status.as_mut().unwrap().security_groups[0].id = "sg-new".into();
    assert!(matches!(
        check(&ni, &template),
        Changed(SECURITY_GROUPS_CHANGED, _)
    ));
    // Neither list belongs to this new generation yet.
    template.metadata.generation = Some(2);
    assert_eq!(check(&ni, &template), Current);
}
