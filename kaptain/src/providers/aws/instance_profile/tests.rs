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

use aws_sdk_iam::primitives::DateTime;

use super::*;

#[test]
fn managed_profiles_require_both_the_template_path_and_owner_tag() {
    let mut profile = InstanceProfile::builder()
        .instance_profile_name("workers")
        .instance_profile_id("profile-id")
        .arn("arn:aws:iam::123456789012:instance-profile/kaptain/uid/workers")
        .create_date(DateTime::from_secs(0))
        .set_roles(Some(Vec::new()))
        .path("/kaptain/uid/")
        .tags(Tag::builder().key(OWNER_TAG).value("uid").build().unwrap())
        .build()
        .unwrap();
    assert!(owned_by(&profile, "uid"));

    profile.path = "/kaptain/other/".into();
    assert!(!owned_by(&profile, "uid"));
    assert!(!owned_by(&profile, "other"));
}
