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

use k8s_openapi::apimachinery::pkg::util::intstr::IntOrString;
use kaptain_api::v1alpha1::AWSNodeTemplateSpec;
use kaptain_api::v1alpha1::aws_node_template::{AMIFamily, EBSVolume, VolumeType};
use thiserror::Error;

use self::expression::Expression;

const DEFAULT_SIZE_GIB: i64 = 20;
const NON_POSITIVE_SIZE: &str = "disk size must be positive";
const AL2023_KUBELET_DEVICE: &str = "/dev/xvda";
const BOTTLEROCKET_KUBELET_DEVICE: &str = "/dev/xvdb";

#[derive(Debug, Error)]
#[error("spec.blockDeviceMappings[{index}].ebs.volumeSizeGiB: {reason}")]
pub(crate) struct DiskError {
    index: usize,
    reason: &'static str,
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
    kubelet_size: Option<i64>,
    dynamic: Vec<DynamicVolume>,
}

struct DynamicVolume {
    index: usize,
    kubelet: bool,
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
            kubelet_size: Some(DEFAULT_SIZE_GIB),
            dynamic: Vec::new(),
        };
        for (index, mapping) in disks.iter().enumerate() {
            result
                .add(index, &mapping.ebs, Some(index) == kubelet)
                .map_err(|reason| DiskError { index, reason })?;
        }
        // Catch known zero divisors even when other operands depend on the machine.
        result.kubelet_gib(None)?;
        Ok(result)
    }

    fn add(&mut self, index: usize, ebs: &EBSVolume, kubelet: bool) -> Result<(), &'static str> {
        let range = volume_limits(ebs.volume_type.as_ref().unwrap_or(&VolumeType::Gp3));
        let size = match &ebs.volume_size_gib {
            None => None, // Snapshot size is not known yet.
            Some(IntOrString::Int(n)) if *n <= 0 => return Err(NON_POSITIVE_SIZE),
            Some(IntOrString::Int(n)) => Some(i64::from(*n)),
            Some(IntOrString::String(input)) => {
                let expression = Expression::parse(input).ok_or("invalid expression")?;
                if expression.uses_ephemeral && !kubelet {
                    return Err("$EPHEMERAL_MIN_DISK_GIB requires the kubelet volume");
                }
                if expression.uses_machine || expression.uses_ephemeral {
                    self.dynamic.push(DynamicVolume {
                        index,
                        kubelet,
                        range,
                        expression,
                    });
                    return Ok(());
                }
                expression.evaluate_gib(None)?
            }
        };
        if size.is_some_and(|gib| !range.contains(&gib)) {
            return Err("disk size outside the EBS volume type range");
        }
        if kubelet {
            self.kubelet_size = size;
        }
        Ok(())
    }

    pub(super) fn kubelet_gib(
        &self,
        machine: Option<DiskInputs>,
    ) -> Result<Option<i64>, DiskError> {
        let mut size = self.kubelet_size;
        for volume in &self.dynamic {
            let gib = volume
                .expression
                .evaluate_gib(machine)
                .map_err(|reason| DiskError {
                    index: volume.index,
                    reason,
                })?
                .map(|requested| volume.clamp(requested));
            if volume.kubelet {
                size = gib;
            }
        }
        Ok(size)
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
