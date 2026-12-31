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
fn savings_plan_rates_match_regional_usage_and_preserve_hourly_precision() {
    let mut prices = SavingsPlanPrices::new();
    let region = "us-west-2";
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
        .properties(
            SavingsPlanOfferingRateProperty::builder()
                .name("region")
                .value(region)
                .build(),
        )
        .unit(SavingsPlanRateUnit::Hours)
        .rate("0.0192345")
        .usage_type("BoxUsage")
        .build();
    add_rate(&mut prices, &rate, "us-east-1", |_| true).unwrap();
    assert!(prices.is_empty());
    add_rate(&mut prices, &rate, region, |_| true).unwrap();
    assert_eq!(
        json!(prices)["m1.small"],
        json!({"computeSavingsPlan": {"3y": {"PartialUpfront": 0.0192345}}})
    );

    rate.rate = Some("0.022".into());
    for usage in ["UnusedBox", "DedicatedUsage"] {
        rate.usage_type = Some(usage.into());
        add_rate(&mut prices, &rate, region, |_| true).unwrap();
    }
    rate.usage_type = Some("BoxUsage".into());
    // The generator skips conflicts for types outside its On-Demand snapshot.
    add_rate(&mut prices, &rate, region, |name| name != "m1.small").unwrap();
    let error = add_rate(&mut prices, &rate, region, |_| true).unwrap_err();
    assert!(error.to_string().contains("conflicting rates for m1.small"));
}
