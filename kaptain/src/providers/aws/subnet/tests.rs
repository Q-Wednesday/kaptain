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
