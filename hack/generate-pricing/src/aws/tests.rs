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

use std::collections::HashSet;

use aws_sdk_pricing::operation::get_products::GetProductsOutput;
use serde_json::{Value, json};

use super::{
    OnDemandPrices, Prices, add_product, merge_on_demand, merge_savings_plans, page_products,
};

#[test]
fn rejects_missing_price_lists_and_repeated_tokens() {
    let mut tokens = HashSet::new();
    let missing = GetProductsOutput::builder().build();
    assert!(page_products(missing, &mut tokens).is_err());

    let page = GetProductsOutput::builder()
        .set_price_list(Some(Vec::new()))
        .next_token("next")
        .build();
    assert!(page_products(page.clone(), &mut tokens).unwrap().is_empty());
    assert!(page_products(page, &mut tokens).is_err());
}

#[test]
fn stores_hourly_prices_in_usd() {
    for (usd, expected) in [("0.1230000000", 0.123), ("1.23456749", 1.23456749)] {
        let item = product(json!({"rate": {"unit": "Hrs", "pricePerUnit": {"USD": usd}}}));
        let mut prices = OnDemandPrices::new();
        add_product(&mut prices, &item).unwrap();
        assert_eq!(prices["example.large"], expected);
    }
}

fn product(dimensions: Value) -> Value {
    json!({
        "product": {"attributes": {"instanceType": "example.large"}},
        "terms": {"OnDemand": {"term": {"priceDimensions": dimensions}}}
    })
}

#[test]
fn rejects_empty_terms_and_price_dimensions() {
    let mut item = product(json!({}));
    let error = add_product(&mut OnDemandPrices::new(), &item).unwrap_err();
    assert!(error.to_string().contains("price dimensions"));

    item["terms"]["OnDemand"] = json!({});
    let error = add_product(&mut OnDemandPrices::new(), &item).unwrap_err();
    assert!(error.to_string().contains("OnDemand terms"));
}

#[test]
fn rejects_conflicting_hourly_prices() {
    let item = product(json!({
        "first": {"unit": "Hrs", "pricePerUnit": {"USD": "0.10"}},
        "second": {"unit": "Hrs", "pricePerUnit": {"USD": "0.12"}}
    }));
    let error = add_product(&mut OnDemandPrices::new(), &item).unwrap_err();
    assert!(error.to_string().contains("conflicting hourly rates"));
}

#[test]
fn skips_non_hourly_rates_but_rejects_missing_units() {
    let mut prices = OnDemandPrices::new();
    let monthly = product(json!({"rate": {"unit": "Mo", "pricePerUnit": {"USD": "1"}}}));
    add_product(&mut prices, &monthly).unwrap();
    assert!(prices.is_empty());

    let missing = product(json!({"rate": {"pricePerUnit": {"USD": "1"}}}));
    let error = add_product(&mut prices, &missing).unwrap_err();
    assert!(error.to_string().contains("missing price unit"));
}

#[test]
fn on_demand_refresh_preserves_plans_only_for_retained_types() {
    let mut prices: Prices = serde_json::from_value(json!({
        "old": {"onDemand": 0.2},
        "kept": {"onDemand": 0.1, "ec2InstanceSavingsPlan": {"1y": {"NoUpfront": 0.07}}}
    }))
    .unwrap();
    let updated = OnDemandPrices::from([("kept".to_owned(), 0.09), ("new".to_owned(), 0.12)]);
    merge_on_demand(&mut prices, updated);
    assert_eq!(
        json!(prices),
        json!({
            "kept": {"onDemand": 0.09, "ec2InstanceSavingsPlan": {"1y": {"NoUpfront": 0.07}}},
            "new": {"onDemand": 0.12}
        })
    );
}

#[test]
fn savings_plan_refresh_replaces_expired_rates_only_for_on_demand_types() {
    let plan = json!({"1y": {"NoUpfront": 0.12}});
    let mut prices = serde_json::from_value(json!({
        "old": {"onDemand": 0.2, "computeSavingsPlan": plan},
        "both": {"onDemand": 0.15}
    }))
    .unwrap();
    let rates = serde_json::from_value(json!({
        "both": {"computeSavingsPlan": plan, "ec2InstanceSavingsPlan": plan},
        "unknown": {"computeSavingsPlan": plan}
    }))
    .unwrap();
    merge_savings_plans(&mut prices, rates);
    assert_eq!(
        json!(prices),
        json!({
            "old": {"onDemand": 0.2},
            "both": {"onDemand": 0.15, "computeSavingsPlan": plan, "ec2InstanceSavingsPlan": plan}
        })
    );
}
