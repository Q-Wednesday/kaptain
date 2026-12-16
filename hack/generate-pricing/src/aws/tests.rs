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

use super::{Prices, add_product, page_products};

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
        let mut prices = Prices::new();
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
    let error = add_product(&mut Prices::new(), &item).unwrap_err();
    assert!(error.to_string().contains("price dimensions"));

    item["terms"]["OnDemand"] = json!({});
    let error = add_product(&mut Prices::new(), &item).unwrap_err();
    assert!(error.to_string().contains("OnDemand terms"));
}

#[test]
fn rejects_conflicting_hourly_prices() {
    let item = product(json!({
        "first": {"unit": "Hrs", "pricePerUnit": {"USD": "0.10"}},
        "second": {"unit": "Hrs", "pricePerUnit": {"USD": "0.12"}}
    }));
    let error = add_product(&mut Prices::new(), &item).unwrap_err();
    assert!(error.to_string().contains("conflicting hourly rates"));
}

#[test]
fn skips_non_hourly_rates_but_rejects_missing_units() {
    let mut prices = Prices::new();
    let monthly = product(json!({"rate": {"unit": "Mo", "pricePerUnit": {"USD": "1"}}}));
    add_product(&mut prices, &monthly).unwrap();
    assert!(prices.is_empty());

    let missing = product(json!({"rate": {"pricePerUnit": {"USD": "1"}}}));
    let error = add_product(&mut prices, &missing).unwrap_err();
    assert!(error.to_string().contains("missing price unit"));
}
