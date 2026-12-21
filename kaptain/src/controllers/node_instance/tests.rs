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

use super::launch::{can_replay, retry_choice};
use crate::labels::{LABEL_CAPACITY_TYPE, LABEL_ZONE};
use crate::model::instance_type::CapacityType::{OnDemand, Spot};
use crate::providers::aws::instance::LaunchFailure::{Capacity, Throttled, Unknown};

#[test]
fn only_confirmed_shortages_relax_preferences_or_switch_capacity() {
    let mut ni: NodeInstance = serde_saphyr::from_str(
        r#"
metadata: {name: worker}
spec:
  templateRef: {kind: AWSNodeTemplate, name: default}
  requirements:
    - {key: kaptain.sh/capacity-type, operator: In, values: [spot, on-demand]}
"#,
    )
    .unwrap();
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
