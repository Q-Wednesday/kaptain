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

//! Regional EC2 specifications and the zones and purchase options AWS advertises.

mod pricing;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Instant;

use aws_sdk_ec2::error::SdkError;
use aws_sdk_ec2::operation::describe_instance_type_offerings::DescribeInstanceTypeOfferingsError;
use aws_sdk_ec2::operation::describe_instance_types::DescribeInstanceTypesError;
use aws_sdk_ec2::operation::describe_spot_price_history::DescribeSpotPriceHistoryError;
use aws_sdk_ec2::types::{
    ArchitectureType, Filter, InstanceTypeInfo, InstanceTypeOffering, LocationType, UsageClassType,
    VirtualizationType,
};
use thiserror::Error;

use self::DiscoveryError::InvalidResponse;
use super::{AWSProvider, filter, sdk_error_message};
use crate::labels::{ARCH_AMD64, ARCH_ARM64};
use crate::providers::instance_type::{CapacityType, HourlyPrice, Offering};

const TYPES_PAGE_SIZE: i32 = 100;
const OFFERINGS_PAGE_SIZE: i32 = 1000;

#[derive(Debug, Error)]
pub(crate) enum DiscoveryError {
    #[error("failed to describe EC2 instance types: {}", sdk_error_message(.0.as_ref()))]
    Types(#[source] Box<SdkError<DescribeInstanceTypesError>>),
    #[error("failed to describe EC2 instance type offerings: {}", sdk_error_message(.0.as_ref()))]
    Offerings(#[source] Box<SdkError<DescribeInstanceTypeOfferingsError>>),
    #[error("failed to describe EC2 Spot price history: {}", sdk_error_message(.0.as_ref()))]
    SpotPrices(#[source] Box<SdkError<DescribeSpotPriceHistoryError>>),
    #[error("{0}")]
    InvalidResponse(&'static str),
}

type InstanceTypes = BTreeMap<String, InstanceSpec>;
type Zones = BTreeMap<String, BTreeSet<String>>;

/// Each refresh replaces just its own snapshot. Readers can keep both across a batch.
#[derive(Clone, Default)]
pub(crate) struct InstanceTypeCatalog {
    types: Arc<InstanceTypes>,
    spot: Arc<pricing::SpotPrices>,
}

struct InstanceSpec {
    architectures: Vec<&'static str>,
    vcpus: i32,
    memory_mib: i64,
    gpu_count: i32,
    max_enis: Option<i32>,
    ipv4_per_eni: Option<i32>,
    zones: BTreeSet<String>,
    // Missing or unrecognized usage classes yield no candidates, even with a price.
    capacity_types: Vec<CapacityType>,
    on_demand: Option<HourlyPrice>,
}

impl AWSProvider {
    pub(crate) async fn instance_types(&self) -> Option<InstanceTypeCatalog> {
        let catalog = self.instance_types.read().await;
        (!catalog.types.is_empty()).then(|| catalog.clone())
    }

    pub(crate) async fn refresh_instance_types(&self) -> Result<(), DiscoveryError> {
        let started = Instant::now();
        let (types, zones) = tokio::try_join!(
            self.describe_instance_types(),
            self.describe_instance_type_offerings()
        )?;
        self.update_instance_types(types, zones, started).await
    }

    async fn update_instance_types(
        &self,
        mut types: InstanceTypes,
        mut zones: Zones,
        started: Instant,
    ) -> Result<(), DiscoveryError> {
        let prices = pricing::on_demand(pricing::SNAPSHOT, self.region()).unwrap_or_else(|error| {
            tracing::warn!(region = self.region(), %error, "Failed to load bundled EC2 prices");
            Default::default()
        });
        let mut type_zones = 0;
        let mut offerings = 0;
        let mut unknown_usage = 0;
        let mut on_demand_prices = 0;
        for (name, spec) in &mut types {
            spec.zones = zones.remove(name).unwrap_or_default();
            spec.on_demand = prices
                .get(name.as_str())
                .copied()
                .and_then(pricing::hourly_price);
            type_zones += spec.zones.len();
            offerings += spec.zones.len() * spec.capacity_types.len();
            unknown_usage += usize::from(spec.capacity_types.is_empty());
            on_demand_prices += usize::from(spec.on_demand.is_some());
            tracing::trace!(
                name,
                architectures = ?spec.architectures,
                vcpus = spec.vcpus,
                memory_mib = spec.memory_mib,
                gpu_count = spec.gpu_count,
                max_enis = spec.max_enis,
                ipv4_per_eni = spec.ipv4_per_eni,
                zones = ?spec.zones,
                capacity_types = ?spec.capacity_types,
                on_demand = ?spec.on_demand,
                "Resolved EC2 instance type"
            );
        }
        if type_zones == 0 {
            return Err(InvalidResponse(
                "no EC2 instance types matched the availability zones",
            ));
        }
        let instance_types = types.len();
        self.instance_types.write().await.types = Arc::new(types);
        tracing::info!(
            region = self.region(),
            instance_types,
            type_zones,
            offerings,
            unknown_usage,
            on_demand_prices,
            elapsed_ms = started.elapsed().as_millis(),
            "Refreshed EC2 instance types"
        );
        Ok(())
    }

    async fn describe_instance_types(&self) -> Result<InstanceTypes, DiscoveryError> {
        let mut pages = self
            .ec2
            .describe_instance_types()
            .filters(
                Filter::builder()
                    .name(filter::VIRTUALIZATION_TYPE)
                    .values(VirtualizationType::Hvm.as_str())
                    .build(),
            )
            .filters(
                Filter::builder()
                    .name(filter::ARCHITECTURE)
                    .values(ArchitectureType::X8664.as_str())
                    .values(ArchitectureType::Arm64.as_str())
                    .build(),
            )
            .into_paginator()
            .page_size(TYPES_PAGE_SIZE)
            .send();
        let mut types = InstanceTypes::new();
        while let Some(page) = pages.next().await {
            let page = page.map_err(|e| DiscoveryError::Types(Box::new(e)))?;
            let entries = page
                .instance_types
                .ok_or(InvalidResponse("missing EC2 instance types"))?;
            types.extend(entries.iter().filter_map(InstanceSpec::from_ec2));
        }
        Ok(types)
    }

    async fn describe_instance_type_offerings(&self) -> Result<Zones, DiscoveryError> {
        let mut pages = self
            .ec2
            .describe_instance_type_offerings()
            .location_type(LocationType::AvailabilityZone)
            .into_paginator()
            .page_size(OFFERINGS_PAGE_SIZE)
            .send();
        let mut zones = Zones::new();
        while let Some(page) = pages.next().await {
            let page = page.map_err(|e| DiscoveryError::Offerings(Box::new(e)))?;
            let offerings = page
                .instance_type_offerings
                .ok_or(InvalidResponse("missing EC2 instance type offerings"))?;
            for offering in offerings {
                let (name, zone) = parse_offering(offering)?;
                zones.entry(name).or_default().insert(zone);
            }
        }
        Ok(zones)
    }
}

fn parse_offering(offering: InstanceTypeOffering) -> Result<(String, String), DiscoveryError> {
    let (Some(name), Some(zone)) = (offering.instance_type, offering.location) else {
        return Err(InvalidResponse("incomplete EC2 offering"));
    };
    if name.as_str().is_empty()
        || zone.is_empty()
        || offering.location_type != Some(LocationType::AvailabilityZone)
    {
        return Err(InvalidResponse("invalid EC2 availability zone offering"));
    }
    Ok((name.as_str().into(), zone))
}

impl InstanceTypeCatalog {
    #[cfg_attr(not(test), expect(dead_code, reason = "pending scheduling simulation"))]
    pub(crate) fn offerings(&self) -> impl Iterator<Item = (&str, Offering)> {
        self.types.iter().flat_map(move |(name, spec)| {
            spec.offerings(name, &self.spot)
                .map(move |offering| (name.as_str(), offering))
        })
    }
}

impl InstanceSpec {
    fn offerings(&self, name: &str, spot: &pricing::SpotPrices) -> impl Iterator<Item = Offering> {
        self.zones.iter().flat_map(move |zone| {
            self.capacity_types.iter().map(move |&capacity_type| {
                let price = match capacity_type {
                    CapacityType::OnDemand => self.on_demand,
                    CapacityType::Spot => spot.price(name, zone),
                };
                Offering {
                    zone: zone.clone(),
                    capacity_type,
                    price,
                }
            })
        })
    }

    fn from_ec2(info: &InstanceTypeInfo) -> Option<(String, Self)> {
        let name = info.instance_type()?.as_str();
        let virtualization = info.supported_virtualization_types();
        if name.is_empty()
            || (!virtualization.is_empty() && !virtualization.contains(&VirtualizationType::Hvm))
        {
            return None;
        }
        let supported = info.processor_info()?.supported_architectures();
        let mut architectures = Vec::new();
        if supported.contains(&ArchitectureType::X8664) {
            architectures.push(ARCH_AMD64);
        }
        if supported.contains(&ArchitectureType::Arm64) {
            architectures.push(ARCH_ARM64);
        }
        let vcpus = info.v_cpu_info()?.default_v_cpus()?;
        let memory_mib = info.memory_info()?.size_in_mib()?;
        if architectures.is_empty() || vcpus <= 0 || memory_mib <= 0 {
            return None;
        }
        let classes = info.supported_usage_classes();
        let mut capacity_types = Vec::new();
        if classes.contains(&UsageClassType::OnDemand) {
            capacity_types.push(CapacityType::OnDemand);
        }
        if classes.contains(&UsageClassType::Spot) {
            capacity_types.push(CapacityType::Spot);
        }
        let network = info.network_info();
        let gpu_count = info
            .gpu_info()
            .into_iter()
            .flat_map(|gpu| gpu.gpus())
            .filter_map(|gpu| gpu.count())
            .sum();
        let spec = Self {
            architectures,
            vcpus,
            memory_mib,
            gpu_count,
            max_enis: network.and_then(|n| n.maximum_network_interfaces()),
            ipv4_per_eni: network.and_then(|n| n.ipv4_addresses_per_interface()),
            capacity_types,
            zones: BTreeSet::new(),
            on_demand: None,
        };
        Some((name.to_owned(), spec))
    }
}

#[cfg(test)]
mod tests;
