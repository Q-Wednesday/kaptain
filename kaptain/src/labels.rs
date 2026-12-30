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

//! Kubernetes node labels and values shared by controllers and providers.

pub(crate) use kaptain_api::core::v1alpha1::common::LABEL_REGISTERED;

pub(crate) const LABEL_ARCH: &str = "kubernetes.io/arch";
pub(crate) const ARCH_AMD64: &str = "amd64";
pub(crate) const ARCH_ARM64: &str = "arm64";
pub(crate) const LABEL_OS: &str = "kubernetes.io/os";
pub(crate) const LABEL_HOSTNAME: &str = "kubernetes.io/hostname";
pub(crate) const LABEL_REGION: &str = "topology.kubernetes.io/region";
pub(crate) const LABEL_ZONE: &str = "topology.kubernetes.io/zone";
pub(crate) const LABEL_CAPACITY_TYPE: &str = "kaptain.sh/capacity-type";
pub(crate) const LABEL_NODE_POOL: &str = "kaptain.sh/nodepool";
pub(crate) const LABEL_INITIALIZED: &str = "kaptain.sh/initialized";
pub(crate) const LABEL_INSTANCE_TYPE: &str = "node.kubernetes.io/instance-type";
pub(crate) const LABEL_INSTANCE_CPU: &str = "kaptain.sh/instance-cpu";
pub(crate) const LABEL_INSTANCE_MEMORY: &str = "kaptain.sh/instance-memory";
pub(crate) const LABEL_INSTANCE_GPU_COUNT: &str = "kaptain.sh/instance-gpu-count";
pub(crate) const LABEL_INSTANCE_GPU_MANUFACTURER: &str = "kaptain.sh/instance-gpu-manufacturer";

const KAPTAIN_PREFIX: &str = "kaptain.sh/";

/// Pairs of CSI topology keys and the corresponding instance catalog keys.
pub(crate) type VolumeAliases = &'static [(&'static str, &'static str)];

pub(crate) fn is_kaptain_label(key: &str) -> bool {
    key.starts_with(KAPTAIN_PREFIX) || key.contains(".kaptain.sh/")
}

pub(crate) fn is_custom_node_label(key: &str) -> bool {
    !is_kaptain_label(key) && !is_kubernetes_key(key)
}

pub(crate) fn is_custom_taint_key(key: &str) -> bool {
    !key.starts_with(KAPTAIN_PREFIX) && !is_kubernetes_key(key)
}

fn is_kubernetes_key(key: &str) -> bool {
    let Some((domain, _)) = key.split_once('/') else {
        return false;
    };
    matches!(domain, "kubernetes.io" | "k8s.io")
        || domain.ends_with(".kubernetes.io")
        || domain.ends_with(".k8s.io")
}
