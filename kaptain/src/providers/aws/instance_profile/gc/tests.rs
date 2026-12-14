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

use aws_sdk_ec2::types::{IamInstanceProfile, IamInstanceProfileAssociationState as State};

use super::*;

#[test]
fn a_sweep_only_retires_unprotected_names_in_the_exact_template_path() {
    let mut profiles = ProfileIndex {
        by_path: HashMap::from([
            (
                "/kaptain/a/".into(),
                vec!["old".into(), "Current".into(), "reserved".into()],
            ),
            ("/kaptain/a/nested/".into(), vec!["unrelated".into()]),
            ("/kaptain/b/".into(), vec!["other".into()]),
        ]),
    };

    assert_eq!(
        profiles.take_retired("a", &["current", "reserved"]),
        ["old"]
    );
    assert_eq!(profiles.take_retired("b", &[]), ["other"]);
    assert!(profiles.take_retired("missing", &[]).is_empty());
}

#[test]
fn only_fully_disassociated_profiles_are_safe_to_release() {
    let mut in_use = HashSet::new();
    for (state, arn, id) in [
        (State::Associating, Some("starting"), None),
        (State::Associated, Some("active"), Some("profile-id")),
        (State::Disassociating, None, Some("stopping")),
        (State::Disassociated, Some("released"), None),
    ] {
        let profile = IamInstanceProfile::builder()
            .set_arn(arn.map(String::from))
            .set_id(id.map(String::from))
            .build();
        let association = IamInstanceProfileAssociation::builder()
            .state(state)
            .iam_instance_profile(profile)
            .build();
        record_association(&mut in_use, association).unwrap();
    }
    assert_eq!(
        in_use,
        HashSet::from(["starting", "active", "profile-id", "stopping"].map(String::from))
    );
    let unknown = IamInstanceProfileAssociation::builder()
        .state(State::Associated)
        .build();
    assert!(record_association(&mut in_use, unknown).is_err());
}
