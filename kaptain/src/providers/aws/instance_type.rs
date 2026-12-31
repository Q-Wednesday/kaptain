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

mod capacity;
mod cpu_normalization;
mod labels;
mod pricing;
mod resolver;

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
use kaptain_pricing::aws::{SavingsPlanError, SavingsPlanPrices};
use thiserror::Error;

pub(crate) use resolver::ResolvedTemplate;

use self::DiscoveryError::InvalidResponse;
use super::subnet::SubnetAvailability;
use super::{AWSProvider, filter, sdk_error_message};
use crate::config::default_vm_memory_overhead_bps;
use crate::labels::{ARCH_AMD64, ARCH_ARM64};
use crate::model::instance_type::{CapacityType, HourlyPrice, Offering};
use crate::model::resources::{RESOURCE_AMD_GPU, RESOURCE_NVIDIA_GPU};
use crate::providers::availability::UnavailableOfferings;

const TYPES_PAGE_SIZE: i32 = 100;
const OFFERINGS_PAGE_SIZE: i32 = 1000;

#[derive(Debug, Error)]
pub(super) enum DiscoveryError {
    #[error("failed to describe EC2 instance types: {}", sdk_error_message(.0.as_ref()))]
    Types(#[source] Box<SdkError<DescribeInstanceTypesError>>),
    #[error("failed to describe EC2 instance type offerings: {}", sdk_error_message(.0.as_ref()))]
    Offerings(#[source] Box<SdkError<DescribeInstanceTypeOfferingsError>>),
    #[error("failed to describe EC2 Spot price history: {}", sdk_error_message(.0.as_ref()))]
    SpotPrices(#[source] Box<SdkError<DescribeSpotPriceHistoryError>>),
    #[error("{}", savings_plan_error_message(.0))]
    SavingsPlans(#[from] SavingsPlanError),
    #[error("{0}")]
    InvalidResponse(&'static str),
}

fn savings_plan_error_message(error: &SavingsPlanError) -> String {
    match error {
        SavingsPlanError::Request(source) => {
            format!("{error}: {}", sdk_error_message(source.as_ref()))
        }
        SavingsPlanError::InvalidResponse(_) => error.to_string(),
    }
}

type InstanceTypes = BTreeMap<String, InstanceSpec>;
type Zones = BTreeMap<String, BTreeSet<String>>;

/// Each refresh replaces just its own snapshot. Each batch sees a consistent set of offerings.
#[derive(Clone)]
pub(crate) struct InstanceTypeCatalog {
    region: String,
    vm_memory_overhead_bps: u16,
    cpu_baseline: Option<f64>,
    types: Arc<InstanceTypes>,
    spot: Arc<pricing::SpotPrices>,
    savings_plans: Arc<SavingsPlanPrices>,
    unavailable: UnavailableOfferings,
    pub(super) subnets: SubnetAvailability,
}

struct InstanceSpec {
    architectures: Vec<&'static str>,
    vcpus: i32,
    /// Relative throughput per vCPU. Capacity and reservations use the physical count.
    cpu_performance_ratio: Option<f64>,
    memory_mib: i64,
    gpus: BTreeMap<&'static str, i32>,
    max_enis: Option<i32>,
    ipv4_per_eni: Option<i32>,
    zones: BTreeSet<String>,
    // Missing or unrecognized usage classes yield no candidates, even with a price.
    capacity_types: Vec<CapacityType>,
    on_demand: Option<HourlyPrice>,
}

impl AWSProvider {
    pub(crate) fn supports_cpu_baseline(name: &str) -> bool {
        cpu_normalization::baseline(name).is_some()
    }

    pub(crate) fn with_vm_memory_overhead(mut self, overhead_bps: u16) -> Self {
        self.instance_types.get_mut().vm_memory_overhead_bps = overhead_bps;
        self
    }

    pub(in crate::providers::aws) async fn instance_types(&self) -> Option<InstanceTypeCatalog> {
        let catalog = self.instance_types.read().await;
        if catalog.types.is_empty() {
            return None;
        }
        if !catalog.unavailable.is_due() {
            return Some(catalog.clone());
        }
        drop(catalog);
        let mut catalog = self.instance_types.write().await;
        catalog.unavailable.expire();
        Some(catalog.clone())
    }

    pub(in crate::providers::aws) async fn record_shortages(
        &self,
        capacity: CapacityType,
        offerings: Vec<(String, String)>,
    ) {
        if offerings.is_empty() {
            return;
        }
        self.instance_types
            .write()
            .await
            .unavailable
            .record(capacity, offerings);
    }

    pub(super) async fn refresh_instance_types(&self) -> Result<(), DiscoveryError> {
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
        let prices = pricing::regional_prices::<pricing::OnDemandPrices>(
            pricing::SNAPSHOT,
            self.region(),
        )
        .unwrap_or_else(|error| {
            tracing::warn!(region = self.region(), %error, "Failed to load bundled EC2 prices");
            Default::default()
        });
        let mut type_zones = 0;
        let mut offerings = 0;
        let mut unknown_usage = 0;
        let mut on_demand_prices = 0;
        let mut types_with_cpu_ratio = 0;
        for (name, spec) in &mut types {
            spec.zones = zones.remove(name).unwrap_or_default();
            spec.cpu_performance_ratio = cpu_normalization::lookup(name);
            spec.on_demand = prices
                .get(name.as_str())
                .and_then(|price| pricing::hourly_price(price.on_demand));
            type_zones += spec.zones.len();
            offerings += spec.zones.len() * spec.capacity_types.len();
            unknown_usage += usize::from(spec.capacity_types.is_empty());
            on_demand_prices += usize::from(spec.on_demand.is_some());
            types_with_cpu_ratio += usize::from(spec.cpu_performance_ratio.is_some());
            tracing::trace!(
                name,
                architectures = ?spec.architectures,
                vcpus = spec.vcpus,
                cpu_performance_ratio = ?spec.cpu_performance_ratio,
                memory_mib = spec.memory_mib,
                gpus = ?spec.gpus,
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
            types_with_cpu_ratio,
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
    pub(super) fn new(region: &str) -> Self {
        Self {
            region: region.into(),
            vm_memory_overhead_bps: default_vm_memory_overhead_bps(),
            cpu_baseline: None,
            types: Arc::default(),
            spot: Arc::default(),
            savings_plans: Arc::new(pricing::bundled_savings_plans(region)),
            unavailable: UnavailableOfferings::default(),
            subnets: SubnetAvailability::default(),
        }
    }

    pub(in crate::providers::aws) fn is_unavailable(
        &self,
        machine: &str,
        zone: &str,
        capacity: CapacityType,
    ) -> bool {
        self.unavailable.contains(machine, zone, capacity)
    }

    /// Look up the cached hourly price for a running offering from this snapshot.
    pub(crate) fn price(
        &self,
        instance_type: &str,
        zone: &str,
        capacity_type: CapacityType,
    ) -> Option<HourlyPrice> {
        match capacity_type {
            CapacityType::OnDemand => self.types.get(instance_type)?.on_demand,
            CapacityType::Spot => self.spot.price(instance_type, zone),
        }
    }

    fn offerings(&self, name: &str, spec: &InstanceSpec, zones: &BTreeSet<&str>) -> Vec<Offering> {
        spec.zones
            .iter()
            .filter(|zone| zones.contains(zone.as_str()))
            .flat_map(|zone| {
                spec.capacity_types.iter().map(move |&capacity_type| {
                    let price = self.price(name, zone, capacity_type);
                    Offering {
                        zone: zone.clone(),
                        capacity_type,
                        price,
                    }
                })
            })
            .collect()
    }
}

impl InstanceSpec {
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
        // VPC CNI assigns Pod IPs on the default network card only.
        let max_enis = network.and_then(|n| {
            if n.network_cards().is_empty() {
                return n.maximum_network_interfaces();
            }
            let index = n.default_network_card_index().unwrap_or_default();
            n.network_cards()
                .iter()
                .find(|card| card.network_card_index() == Some(index))?
                .maximum_network_interfaces()
        });
        let mut gpus = BTreeMap::new();
        for gpu in info.gpu_info().into_iter().flat_map(|info| info.gpus()) {
            let resource = match gpu.manufacturer()?.to_ascii_lowercase().as_str() {
                "nvidia" => RESOURCE_NVIDIA_GPU,
                "amd" => RESOURCE_AMD_GPU,
                _ => continue,
            };
            if let Some(count) = gpu.count().filter(|&n| n > 0) {
                *gpus.entry(resource).or_default() += count;
            }
        }
        let spec = Self {
            architectures,
            vcpus,
            cpu_performance_ratio: None,
            memory_mib,
            gpus,
            max_enis,
            ipv4_per_eni: network.and_then(|n| n.ipv4_addresses_per_interface()),
            capacity_types,
            zones: BTreeSet::new(),
            on_demand: None,
        };
        Some((name.to_owned(), spec))
    }
}

#[cfg(test)]
pub(super) mod tests;
