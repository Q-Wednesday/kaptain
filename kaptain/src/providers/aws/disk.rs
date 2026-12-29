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

//! Validate every EBS mapping, counting only the kubelet volume as ephemeral storage.

mod expression;

use std::ops::RangeInclusive;
use std::sync::Arc;

use k8s_openapi::apimachinery::pkg::util::intstr::IntOrString;
use kaptain_api::aws::v1alpha1::AWSNodeTemplateSpec;
use kaptain_api::aws::v1alpha1::node_template::{
    AMIFamily, BlockDeviceMapping, EBSVolume, VolumeType,
};
use thiserror::Error;

use self::expression::Expression;

const DEFAULT_SIZE_GIB: i64 = 20;
const NON_POSITIVE_SIZE: &str = "disk size must be positive";
pub(super) const AL2023_KUBELET_DEVICE: &str = "/dev/xvda";
const BOTTLEROCKET_KUBELET_DEVICE: &str = "/dev/xvdb";

#[derive(Debug, Error)]
pub(crate) enum DiskError {
    #[error("spec.blockDeviceMappings[{index}].ebs.volumeSizeGiB: {reason}")]
    Size { index: usize, reason: &'static str },
    #[error(
        "spec.blockDeviceMappings[{index}].rootVolume: AL2023 requires {AL2023_KUBELET_DEVICE} for kubelet storage"
    )]
    UnsupportedRoot { index: usize },
}

pub(crate) fn validate_disks(spec: &AWSNodeTemplateSpec) -> Result<(), DiskError> {
    Disks::parse(spec).map(|_| ())
}

#[derive(Clone, Copy)]
pub(super) struct DiskInputs {
    pub(super) vcpus: i32,
    pub(super) memory_mib: i64,
}

pub(super) struct Disks {
    kubelet: Option<usize>,
    fixed: Arc<[Option<i64>]>,
    dynamic: Vec<DynamicVolume>,
}

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct DiskSizes {
    pub(super) kubelet_gib: Option<i64>,
    sizes: Arc<[Option<i64>]>,
}

struct DynamicVolume {
    index: usize,
    range: RangeInclusive<i64>,
    expression: Expression,
}

impl Disks {
    pub(super) fn parse(spec: &AWSNodeTemplateSpec) -> Result<Self, DiskError> {
        let disks = &spec.block_device_mappings;
        let default_device = match spec.ami_family {
            AMIFamily::AL2023 => AL2023_KUBELET_DEVICE,
            AMIFamily::Bottlerocket => BOTTLEROCKET_KUBELET_DEVICE,
        };
        let kubelet = disks
            .iter()
            .position(|d| d.root_volume)
            .or_else(|| disks.iter().position(|d| d.device_name == default_device));
        let mut result = Self {
            kubelet,
            fixed: vec![None; disks.len()].into(),
            dynamic: Vec::new(),
        };
        for (index, mapping) in disks.iter().enumerate() {
            if mapping.root_volume
                && matches!(spec.ami_family, AMIFamily::AL2023)
                && mapping.device_name != AL2023_KUBELET_DEVICE
            {
                return Err(DiskError::UnsupportedRoot { index });
            }
            result
                .add(index, &mapping.ebs)
                .map_err(|reason| DiskError::Size { index, reason })?;
        }
        Ok(result)
    }

    fn add(&mut self, index: usize, ebs: &EBSVolume) -> Result<(), &'static str> {
        let range = volume_limits(ebs.volume_type.as_ref().unwrap_or(&VolumeType::Gp3));
        let size = match &ebs.volume_size_gib {
            None => None, // Snapshot size is not known yet.
            Some(IntOrString::Int(n)) if *n <= 0 => return Err(NON_POSITIVE_SIZE),
            Some(IntOrString::Int(n)) => Some(i64::from(*n)),
            Some(IntOrString::String(input)) => {
                let expression = Expression::parse(input).ok_or("invalid expression")?;
                if expression.uses_ephemeral && self.kubelet != Some(index) {
                    return Err("$EPHEMERAL_MIN_DISK_GIB requires the kubelet volume");
                }
                // Evaluate once without machine inputs to catch known zero divisors.
                let value = expression.evaluate_gib(None)?;
                if value.is_none() {
                    self.dynamic.push(DynamicVolume {
                        index,
                        range,
                        expression,
                    });
                    return Ok(());
                }
                value
            }
        };
        if size.is_some_and(|gib| !range.contains(&gib)) {
            return Err("disk size outside the EBS volume type range");
        }
        Arc::make_mut(&mut self.fixed)[index] = size;
        Ok(())
    }

    pub(super) fn resolve(&self, machine: DiskInputs) -> Result<DiskSizes, DiskError> {
        // Fixed mappings are shared across the catalog. Copy only for dynamic sizes.
        let mut sizes = self.fixed.clone();
        for volume in &self.dynamic {
            let size = volume
                .expression
                .evaluate_gib(Some(machine))
                .map_err(|reason| DiskError::Size {
                    index: volume.index,
                    reason,
                })?;
            Arc::make_mut(&mut sizes)[volume.index] = size.map(|n| volume.clamp(n));
        }
        let kubelet_gib = self
            .kubelet
            .map_or(Some(DEFAULT_SIZE_GIB), |index| sizes[index]);
        Ok(DiskSizes { kubelet_gib, sizes })
    }
}

impl DiskSizes {
    /// Use the exact sizes that were used to compute this candidate's capacity.
    pub(super) fn mappings(
        &self,
        spec: &AWSNodeTemplateSpec,
    ) -> Result<Vec<BlockDeviceMapping>, DiskError> {
        let mut mappings = spec.block_device_mappings.clone();
        for (index, (mapping, size)) in mappings
            .iter_mut()
            .zip(self.sizes.iter().copied())
            .enumerate()
        {
            if size.is_none() && mapping.ebs.volume_size_gib.is_some() {
                return Err(DiskError::Size {
                    index,
                    reason: "cannot launch with unresolved $EPHEMERAL_MIN_DISK_GIB",
                });
            }
            // All EBS ranges fit in i32. Snapshot-only mappings keep their size unset.
            mapping.ebs.volume_size_gib = size.map(|n| IntOrString::Int(n as i32));
        }
        Self::apply_mapping_defaults(&mut mappings);
        Ok(mappings)
    }

    /// Shared by launch and drift. Leave the configured size or expression untouched.
    pub(super) fn apply_mapping_defaults(mappings: &mut Vec<BlockDeviceMapping>) {
        for mapping in mappings.iter_mut() {
            mapping.ebs.volume_type.get_or_insert(VolumeType::Gp3);
            mapping.root_volume = false; // Only used to select kubelet storage.
        }
        if !mappings
            .iter()
            .any(|m| m.device_name == AL2023_KUBELET_DEVICE)
        {
            mappings.push(BlockDeviceMapping {
                device_name: AL2023_KUBELET_DEVICE.into(),
                root_volume: false,
                ebs: EBSVolume {
                    volume_type: Some(VolumeType::Gp3),
                    volume_size_gib: Some(IntOrString::Int(DEFAULT_SIZE_GIB as i32)),
                    encrypted: Some(true),
                    delete_on_termination: Some(true),
                    iops: None,
                    throughput: None,
                    kms_key_id: None,
                    snapshot_id: None,
                },
            });
        }
        mappings.sort_unstable_by(|a, b| a.device_name.cmp(&b.device_name));
    }
}

impl DynamicVolume {
    fn clamp(&self, requested: i64) -> i64 {
        let adjusted = requested.clamp(*self.range.start(), *self.range.end());
        if adjusted != requested {
            tracing::debug!(
                requested_gib = requested,
                adjusted_gib = adjusted,
                "Adjusted disk size to EBS limits"
            );
        }
        adjusted
    }
}

fn volume_limits(kind: &VolumeType) -> RangeInclusive<i64> {
    // EC2 LaunchTemplateEbsBlockDeviceRequest.VolumeSize limits in GiB.
    match kind {
        VolumeType::Standard => 1..=1_024,
        VolumeType::Gp2 => 1..=16_384,
        VolumeType::Gp3 => 1..=65_536,
        VolumeType::Io1 => 4..=16_384,
        VolumeType::Io2 => 4..=65_536,
        VolumeType::St1 | VolumeType::Sc1 => 125..=16_384,
    }
}

#[cfg(test)]
mod tests;
