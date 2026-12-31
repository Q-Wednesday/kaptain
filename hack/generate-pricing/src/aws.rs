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

use std::collections::{BTreeMap, HashSet};

use anyhow::{Context, Result, ensure};
use aws_config::{BehaviorVersion, Region};
use aws_sdk_pricing::operation::get_products::GetProductsOutput;
use aws_sdk_pricing::types::{Filter, FilterType};
use kaptain_pricing::aws::{SavingsPlanPrices, SavingsPlanRates, SavingsPlansClient};
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub(super) type Prices = BTreeMap<String, InstancePrices>;
type OnDemandPrices = BTreeMap<String, f64>;

/// Hourly USD rates for one Linux instance type in a region.
#[derive(Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct InstancePrices {
    on_demand: f64,
    #[serde(flatten)]
    savings_plans: SavingsPlanRates,
}

pub(super) struct Client {
    ec2: aws_sdk_ec2::Client,
    pricing: aws_sdk_pricing::Client,
    savings_plans: SavingsPlansClient,
}

impl Client {
    pub(super) async fn load() -> Self {
        // The Pricing endpoint is independent of the product's regionCode.
        let config = aws_config::defaults(BehaviorVersion::latest())
            .region(Region::new("us-east-1"))
            .load()
            .await;
        Self {
            ec2: aws_sdk_ec2::Client::new(&config),
            pricing: aws_sdk_pricing::Client::new(&config),
            savings_plans: SavingsPlansClient::new(&config),
        }
    }

    pub(super) async fn all_regions(&self) -> Result<Vec<String>> {
        let response = self
            .ec2
            .describe_regions()
            .all_regions(true)
            .send()
            .await
            .context("discovering commercial AWS regions")?;
        let regions = response.regions.unwrap_or_default();
        ensure!(!regions.is_empty(), "DescribeRegions returned no regions");
        regions
            .into_iter()
            .map(|region| {
                region
                    .region_name
                    .filter(|name| !name.is_empty())
                    .context("DescribeRegions returned an unnamed region")
            })
            .collect()
    }

    pub(super) async fn refresh_on_demand(&self, region: &str, current: &mut Prices) -> Result<()> {
        let mut prices = OnDemandPrices::new();
        for (family, tenancy) in [
            ("Compute Instance", "Shared"),
            ("Compute Instance (bare metal)", "Dedicated"),
        ] {
            self.add_family_prices(&mut prices, region, family, tenancy)
                .await?;
            // Bare metal isn't available in every region, but shared instances must be present.
            ensure!(
                !prices.is_empty(),
                "no hourly USD prices returned for {family}"
            );
        }
        merge_on_demand(current, prices);
        Ok(())
    }

    pub(super) async fn refresh_savings_plans(
        &self,
        region: &str,
        prices: &mut Prices,
    ) -> Result<usize> {
        let rates = self
            .savings_plans
            .rates(region, |name| prices.contains_key(name))
            .await?;
        let covered = rates.len();
        merge_savings_plans(prices, rates);
        Ok(covered)
    }

    async fn add_family_prices(
        &self,
        prices: &mut OnDemandPrices,
        region: &str,
        family: &str,
        tenancy: &str,
    ) -> Result<()> {
        let mut request = self.pricing.get_products().service_code("AmazonEC2");
        for (field, value) in [
            ("regionCode", region),
            ("productFamily", family),
            ("tenancy", tenancy),
            ("operatingSystem", "Linux"),
            ("preInstalledSw", "NA"),
            ("capacitystatus", "Used"),
            ("marketoption", "OnDemand"),
        ] {
            request = request.filters(
                Filter::builder()
                    .r#type(FilterType::TermMatch)
                    .field(field)
                    .value(value)
                    .build()?,
            );
        }
        let mut pages = request.into_paginator().send();
        let mut seen_tokens = HashSet::new();
        while let Some(page) = pages.next().await {
            let page = page.with_context(|| format!("GetProducts for {family}"))?;
            for item in page_products(page, &mut seen_tokens)? {
                let product = serde_json::from_str(&item).context("parsing EC2 product")?;
                add_product(prices, &product)?;
            }
        }
        Ok(())
    }
}

// On-Demand defines the available instance types. Keep the SP rates of retained types.
fn merge_on_demand(current: &mut Prices, prices: OnDemandPrices) {
    current.retain(|name, _| prices.contains_key(name));
    for (name, price) in prices {
        current.entry(name).or_default().on_demand = price;
    }
}

// Clear expired combinations even when a type no longer has any plan rates.
fn merge_savings_plans(prices: &mut Prices, mut rates: SavingsPlanPrices) {
    for (name, price) in prices {
        price.savings_plans = rates.remove(name).unwrap_or_default();
    }
}

// The SDK's item stream hides missing lists and treats repeated tokens as completion.
fn page_products(
    page: GetProductsOutput,
    seen_tokens: &mut HashSet<String>,
) -> Result<Vec<String>> {
    let products = page.price_list.context("GetProducts omitted PriceList")?;
    if let Some(token) = page.next_token.filter(|token| !token.is_empty()) {
        ensure!(seen_tokens.insert(token), "GetProducts repeated NextToken");
    }
    Ok(products)
}

fn add_product(prices: &mut OnDemandPrices, product: &Value) -> Result<()> {
    let name = product["product"]["attributes"]["instanceType"]
        .as_str()
        .context("missing instanceType")?;
    let terms = product["terms"]["OnDemand"]
        .as_object()
        .filter(|terms| !terms.is_empty())
        .with_context(|| format!("missing OnDemand terms for {name}"))?;
    for term in terms.values() {
        let dimensions = term["priceDimensions"]
            .as_object()
            .filter(|dimensions| !dimensions.is_empty())
            .with_context(|| format!("missing price dimensions for {name}"))?;
        for dimension in dimensions.values() {
            add_dimension(prices, name, dimension)?;
        }
    }
    Ok(())
}

fn add_dimension(prices: &mut OnDemandPrices, name: &str, dimension: &Value) -> Result<()> {
    let unit = dimension["unit"]
        .as_str()
        .filter(|unit| !unit.is_empty())
        .with_context(|| format!("missing price unit for {name}"))?;
    if unit != "Hrs" {
        return Ok(());
    }
    let usd = dimension["pricePerUnit"]["USD"]
        .as_str()
        .context("missing USD rate")?;
    let price = usd
        .parse::<f64>()
        .with_context(|| format!("invalid hourly rate for {name}"))?;
    if price == 0.0 {
        return Ok(());
    }
    ensure!(
        price.is_finite() && price > 0.0,
        "invalid hourly rate for {name}"
    );
    if let Some(previous) = prices.insert(name.to_owned(), price) {
        ensure!(previous == price, "conflicting hourly rates for {name}");
    }
    Ok(())
}

#[cfg(test)]
mod tests;
