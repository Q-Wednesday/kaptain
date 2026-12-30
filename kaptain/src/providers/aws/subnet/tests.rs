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
use crate::providers::aws::tests::assert_filters;

#[test]
fn filters_combine_subnet_id_and_tags() {
    let term = SubnetSelectorTerm {
        id: Some("subnet-aaaa".into()),
        tags: BTreeMap::from([("purpose".into(), "batch".into())]),
    };

    assert_filters(
        &filters(&term).unwrap(),
        &[("subnet-id", "subnet-aaaa"), ("tag:purpose", "batch")],
    );
}

#[tokio::test(start_paused = true)]
async fn stale_ip_counts_expire_without_dropping_other_templates() {
    let mut availability = SubnetAvailability::default();
    let subnets = [Subnet {
        id: "subnet-a".into(),
        zone: "a".into(),
    }];
    availability.update([("subnet-a".into(), Some(0))]);
    availability.update([("subnet-b".into(), Some(10))]);
    assert_eq!(availability.select(&subnets, None)["a"], None);
    tokio::time::advance(SUBNET_IP_TTL).await;
    assert_eq!(availability.select(&subnets, None)["a"], Some("subnet-a"));
}
