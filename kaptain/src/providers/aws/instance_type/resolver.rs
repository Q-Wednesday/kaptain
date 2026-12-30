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

//! Turn one regional snapshot into candidates for a resolved template.

use std::collections::BTreeSet;
use std::sync::{Arc, Weak};

use kaptain_api::aws::v1alpha1::AWSNodeTemplate;

use super::{InstanceSpec, InstanceTypeCatalog, InstanceTypes, cpu_normalization, pricing};
use crate::model::instance_type::{InstanceResources, InstanceType};
use crate::providers::aws::disk::{DiskError, DiskInputs, DiskSizes, Disks};
use crate::providers::aws::launch_template::LaunchTemplateError::{self, Invalid};
use crate::providers::aws::{AMIS_READY, validate_launch_family};
use crate::runtime::conditions::{STATUS_TRUE, condition_status};

pub(crate) struct ResolvedTemplate {
    version: Option<String>,
    cpu_baseline: Option<f64>,
    specs: Weak<InstanceTypes>,
    prices: Weak<pricing::SpotPrices>,
    shortage_revision: u64,
    available_zones: Vec<String>,
    pub(crate) types: Arc<[InstanceType]>,
}

impl InstanceSpec {
    fn disk_sizes(&self, disks: &Disks) -> Result<DiskSizes, DiskError> {
        disks.resolve(DiskInputs {
            vcpus: self.vcpus,
            memory_mib: self.memory_mib,
        })
    }
}

impl InstanceTypeCatalog {
    /// Scope CPU units to this snapshot. Other batches and launch replays share the raw catalog.
    pub(crate) fn with_cpu_baseline(
        mut self,
        name: Option<&str>,
    ) -> Result<Self, LaunchTemplateError> {
        self.cpu_baseline = name
            .map(|name| {
                self.types
                    .get(name)
                    .and_then(|spec| spec.cpu_performance_ratio)
                    .or_else(|| cpu_normalization::baseline(name))
                    .ok_or(Invalid("Missing CPU baseline measurement"))
            })
            .transpose()?;
        Ok(self)
    }

    pub(in crate::providers::aws) fn image_matches(
        &self,
        template: &AWSNodeTemplate,
        machine: &str,
        image_id: &str,
    ) -> Option<bool> {
        let status = template.status.as_ref()?;
        let spec = self.types.get(machine)?;
        if status.amis.is_empty()
            || validate_launch_family(&template.spec.ami_family).is_err()
            || condition_status(&status.conditions, AMIS_READY, template.metadata.generation)
                != STATUS_TRUE
        {
            return None;
        }
        // A launch chooses one AMI. An existing instance may use any compatible AMI.
        let ami = status.amis.iter().find(|ami| ami.id == image_id);
        Some(ami.is_some_and(|ami| {
            spec.architectures
                .iter()
                .any(|arch| spec.matches_ami(ami, arch))
        }))
    }

    // A running machine is still valid if its AMI or zone vanished from current offerings.
    pub(crate) fn launched_resources(
        &self,
        template: &AWSNodeTemplate,
        name: &str,
    ) -> Result<InstanceResources, LaunchTemplateError> {
        let spec = self
            .types
            .get(name)
            .ok_or(Invalid("launched EC2 type missing from catalog"))?;
        let arch = spec
            .architectures
            .first()
            .ok_or(Invalid("missing EC2 architecture"))?;
        let disks = Disks::parse(&template.spec)?;
        let sizes = spec.disk_sizes(&disks)?;
        spec.resources(
            &template.spec,
            arch,
            sizes.kubelet_gib,
            self.vm_memory_overhead_bps,
            self.cpu_baseline,
        )
        .ok_or(Invalid("cannot resolve launched instance resources"))
    }

    /// Reuse a template only while its spec, resolved status and regional snapshots match.
    pub(crate) fn resolve(
        &self,
        template: &AWSNodeTemplate,
        cached: Option<ResolvedTemplate>,
    ) -> Result<ResolvedTemplate, DiskError> {
        let version = &template.metadata.resource_version;
        // Weak references let an old regional snapshot be freed between batches.
        let specs = Arc::downgrade(&self.types);
        let prices = Arc::downgrade(&self.spot);
        let shortage_revision = self.unavailable.revision();
        // IP counts can cross zero without changing the template's resourceVersion.
        let subnets = template
            .status
            .as_ref()
            .map(|s| s.subnets.as_slice())
            .unwrap_or_default();
        let zones: BTreeSet<_> = self
            .subnets
            .select(subnets, None)
            .into_iter()
            .filter_map(|(zone, id)| id.map(|_| zone))
            .collect();
        if let Some(entry) = cached
            && version.is_some()
            && entry.version == *version
            && entry.cpu_baseline == self.cpu_baseline
            && entry.specs.ptr_eq(&specs)
            && entry.prices.ptr_eq(&prices)
            && entry.shortage_revision == shortage_revision
            && entry
                .available_zones
                .iter()
                .map(String::as_str)
                .eq(zones.iter().copied())
        {
            return Ok(entry);
        }
        let mut machines =
            self.candidates(template, &zones, self.types.iter(), |machine, _, _| machine)?;
        machines.retain_mut(|machine| {
            machine.offerings.retain(|offer| {
                !self.is_unavailable(&machine.name, &offer.zone, offer.capacity_type)
            });
            !machine.offerings.is_empty()
        });
        let entry = ResolvedTemplate {
            version: version.clone(),
            cpu_baseline: self.cpu_baseline,
            specs,
            prices,
            shortage_revision,
            available_zones: zones.into_iter().map(str::to_owned).collect(),
            types: machines.into(),
        };
        let types = &entry.types;
        tracing::debug!(
            template = template.metadata.name.as_deref().unwrap_or_default(),
            instance_types = types.len(),
            offerings = types.iter().map(|t| t.offerings.len()).sum::<usize>(),
            priced = types
                .iter()
                .flat_map(|t| &t.offerings)
                .filter(|o| o.price.is_some())
                .count(),
            "Resolved provisioning candidates"
        );
        Ok(entry)
    }

    /// Launch applies shortages after matching requirements, so replay can use the original exclusions.
    pub(in crate::providers::aws) fn launch_candidates<'t>(
        &self,
        template: &'t AWSNodeTemplate,
        names: &[String],
    ) -> Result<Vec<(InstanceType, &'t str, DiskSizes)>, DiskError> {
        let types = names
            .iter()
            .filter_map(|name| self.types.get_key_value(name));
        // Launch checks the selected or recorded subnets separately from EC2 availability.
        let zones = template
            .status
            .iter()
            .flat_map(|s| &s.subnets)
            .map(|s| s.zone.as_str())
            .collect();
        self.candidates(template, &zones, types, |machine, image, sizes| {
            (machine, image, sizes.clone())
        })
    }

    fn candidates<'a, 't, T>(
        &self,
        template: &'t AWSNodeTemplate,
        zones: &BTreeSet<&str>,
        types: impl Iterator<Item = (&'a String, &'a InstanceSpec)>,
        select: impl Fn(InstanceType, &'t str, &DiskSizes) -> T,
    ) -> Result<Vec<T>, DiskError> {
        // A previous controller version may have published Ready for this family.
        if validate_launch_family(&template.spec.ami_family).is_err() {
            return Ok(Vec::new());
        }
        let disks = Disks::parse(&template.spec)?;
        let Some(status) = &template.status else {
            return Ok(Vec::new());
        };
        if zones.is_empty() || status.amis.is_empty() {
            return Ok(Vec::new());
        }
        let mut candidates = Vec::new();
        let mut invalid_disks = 0;
        for (name, spec) in types {
            // AL2023 does not support first-generation Graviton.
            if name.starts_with("a1.") {
                continue;
            }
            let Ok(sizes) = spec.disk_sizes(&disks) else {
                invalid_disks += 1;
                continue;
            };
            for arch in &spec.architectures {
                if let Some((machine, image)) =
                    self.resolve_type(template, zones, name, spec, arch, sizes.kubelet_gib)
                {
                    candidates.push(select(machine, image, &sizes));
                }
            }
        }
        if invalid_disks > 0 {
            tracing::warn!(
                template = template.metadata.name.as_deref().unwrap_or_default(),
                invalid_disks,
                "Skipped instance types with invalid EBS volume sizes"
            );
        }
        Ok(candidates)
    }

    fn resolve_type<'t>(
        &self,
        template: &'t AWSNodeTemplate,
        zones: &BTreeSet<&str>,
        name: &str,
        spec: &InstanceSpec,
        arch: &str,
        storage: Option<i64>,
    ) -> Option<(InstanceType, &'t str)> {
        let ami = template
            .status
            .as_ref()?
            .amis
            .iter()
            .filter(|ami| spec.matches_ami(ami, arch))
            .min_by_key(|ami| &ami.id)?;
        let offerings = self.offerings(name, spec, zones);
        if offerings.is_empty() {
            return None;
        }
        let InstanceResources {
            capacity,
            allocatable,
            ..
        } = spec.resources(
            &template.spec,
            arch,
            storage,
            self.vm_memory_overhead_bps,
            self.cpu_baseline,
        )?;
        let labels = spec.labels(name, &self.region, arch);
        tracing::trace!(
            template = template.metadata.name.as_deref().unwrap_or_default(),
            name,
            ?labels,
            ?capacity,
            ?allocatable,
            ?offerings,
            "Resolved template instance type"
        );
        let machine = InstanceType {
            name: name.into(),
            labels,
            capacity,
            allocatable,
            offerings,
        };
        Some((machine, &ami.id))
    }
}
