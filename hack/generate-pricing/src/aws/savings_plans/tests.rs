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

use aws_sdk_savingsplans::types::{ParentSavingsPlanOffering, SavingsPlanOfferingRateProperty};
use serde_json::json;

use super::*;

#[test]
fn matches_used_capacity_and_keeps_the_original_hourly_rate() {
    let mut prices: Prices = serde_json::from_value(json!({
        "m1.small": {"onDemand": 0.044}
    }))
    .unwrap();
    let mut rate = SavingsPlanOfferingRate::builder()
        .savings_plan_offering(
            ParentSavingsPlanOffering::builder()
                .plan_type(SavingsPlanType::Compute)
                .duration_seconds(THREE_YEARS_SECONDS)
                .payment_option(SavingsPlanPaymentOption::PartialUpfront)
                .currency(CurrencyCode::Usd)
                .build(),
        )
        .properties(
            SavingsPlanOfferingRateProperty::builder()
                .name("instanceType")
                .value("m1.small")
                .build(),
        )
        .unit(SavingsPlanRateUnit::Hours)
        .rate("0.019")
        .usage_type("BoxUsage")
        .build();
    add_rate(&mut prices, &rate).unwrap();
    assert_eq!(
        json!(prices)["m1.small"],
        json!({"onDemand": 0.044, "computeSavingsPlan": {"3y": {"PartialUpfront": 0.019}}})
    );

    rate.rate = Some("0.022".into());
    for usage in ["UnusedBox", "DedicatedUsage"] {
        rate.usage_type = Some(usage.into());
        add_rate(&mut prices, &rate).unwrap();
    }
    rate.usage_type = Some("BoxUsage".into());
    assert!(add_rate(&mut prices, &rate).is_err());
}

#[test]
fn counts_each_instance_type_with_any_plan_once() {
    let plan = json!({"1y": {"NoUpfront": 0.12}});
    let prices = serde_json::from_value(json!({
        "none": {"onDemand": 0.2},
        "compute": {"onDemand": 0.2, "computeSavingsPlan": plan},
        "ec2": {"onDemand": 0.2, "ec2InstanceSavingsPlan": plan},
        "both": {"onDemand": 0.2, "computeSavingsPlan": plan, "ec2InstanceSavingsPlan": plan}
    }))
    .unwrap();
    assert_eq!(covered_instance_types(&prices), 3);
}
