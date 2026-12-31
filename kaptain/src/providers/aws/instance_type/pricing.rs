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

//! Regional On-Demand and Savings Plans rates and zonal Linux Spot quotes.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::SystemTime;

use aws_sdk_ec2::primitives::DateTime;
use aws_sdk_ec2::types::{RiProductDescription, SpotPrice};
use kaptain_pricing::aws::SavingsPlanPrices;
use serde::Deserialize;
use serde_json::value::RawValue;

use super::{AWSProvider, DiscoveryError, HourlyPrice};

const SPOT_PAGE_SIZE: i32 = 1000;
pub(super) const SNAPSHOT: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/data/aws_pricing.json"
));

// Instance discovery decodes On-Demand independently of the Savings Plans cache.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct InstancePrice {
    pub(super) on_demand: f64,
}

pub(super) type OnDemandPrices<'a> = HashMap<&'a str, InstancePrice>;

pub(super) fn bundled_savings_plans(region: &str) -> SavingsPlanPrices {
    let mut prices =
        regional_prices::<SavingsPlanPrices>(SNAPSHOT, region).unwrap_or_else(|error| {
            tracing::warn!(region, %error, "Failed to load bundled Savings Plans rates");
            SavingsPlanPrices::new()
        });
    prices.retain(|_, rates| !rates.is_empty());
    prices
}

pub(super) fn regional_prices<'a, T: Deserialize<'a> + Default>(
    snapshot: &'a str,
    region: &str,
) -> serde_json::Result<T> {
    // Borrow each region as a JSON slice. Only decode prices for our region.
    let regions: HashMap<&str, &RawValue> = serde_json::from_str(snapshot)?;
    match regions.get(region) {
        Some(data) => serde_json::from_str(data.get()),
        None => Ok(T::default()),
    }
}

pub(super) fn hourly_price(usd: f64) -> Option<HourlyPrice> {
    let micros = (usd * 1_000_000.0).round();
    (micros >= 1.0 && micros < u64::MAX as f64).then_some(HourlyPrice(micros as u64))
}

type ZonalPrices = HashMap<String, (DateTime, HourlyPrice)>;

#[derive(Default)]
pub(super) struct SpotPrices {
    by_type: HashMap<String, ZonalPrices>,
}

impl SpotPrices {
    pub(super) fn price(&self, name: &str, zone: &str) -> Option<HourlyPrice> {
        self.by_type.get(name)?.get(zone).map(|&(_, price)| price)
    }

    pub(super) fn record(&mut self, quote: SpotPrice) {
        let (Some(name), Some(zone), Some(time)) = (
            quote.instance_type,
            quote.availability_zone,
            quote.timestamp,
        ) else {
            return;
        };
        let usd = quote.spot_price.and_then(|s| s.parse().ok());
        let Some(price) = usd.and_then(hourly_price) else {
            return;
        };
        let zones = self.by_type.entry(name.as_str().into()).or_default();
        let latest = zones.entry(zone).or_insert((time, price));
        if time > latest.0 {
            *latest = (time, price);
        }
    }
}

impl AWSProvider {
    pub(in crate::providers::aws) async fn refresh_savings_plans(
        &self,
    ) -> Result<(), DiscoveryError> {
        let prices = self.savings_plans.rates(self.region(), |_| true).await?;
        let instance_types = prices.len();
        self.instance_types.write().await.savings_plans = Arc::new(prices);
        tracing::info!(
            region = self.region(),
            instance_types,
            "Refreshed EC2 Savings Plans rates"
        );
        Ok(())
    }

    pub(in crate::providers::aws) async fn refresh_spot_prices(
        &self,
    ) -> Result<(), DiscoveryError> {
        // EC2 includes the price in effect at StartTime, even if it changed earlier.
        let mut pages = self
            .ec2
            .describe_spot_price_history()
            .product_descriptions(RiProductDescription::LinuxUnix.as_str())
            .start_time(SystemTime::now().into())
            .into_paginator()
            .page_size(SPOT_PAGE_SIZE)
            .send();
        let mut prices = SpotPrices::default();
        while let Some(page) = pages.next().await {
            let page = page.map_err(|e| DiscoveryError::SpotPrices(Box::new(e)))?;
            let history = page
                .spot_price_history
                .ok_or(DiscoveryError::InvalidResponse(
                    "missing EC2 Spot price history",
                ))?;
            for quote in history {
                prices.record(quote);
            }
        }
        if prices.by_type.is_empty() {
            return Err(DiscoveryError::InvalidResponse(
                "EC2 returned no usable Spot prices",
            ));
        }
        let quotes: usize = prices.by_type.values().map(HashMap::len).sum();
        self.instance_types.write().await.spot = Arc::new(prices);
        tracing::info!(region = self.region(), quotes, "Refreshed EC2 Spot prices");
        Ok(())
    }
}
