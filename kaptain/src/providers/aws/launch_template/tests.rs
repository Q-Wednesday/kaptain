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

use aws_sdk_eks::types::{Certificate, Cluster as EKSCluster, KubernetesNetworkConfigResponse};
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use kaptain_api::v1alpha1::NodeInstance;
use serde_json::json;

use super::*;
use crate::labels::{LABEL_CAPACITY_TYPE, LABEL_INSTANCE_TYPE, LABEL_ZONE};
use crate::providers::instance_type::CapacityType;

fn cluster() -> Cluster {
    let eks = EKSCluster::builder()
        .name("demo")
        .endpoint("https://example.invalid")
        .certificate_authority(Certificate::builder().data("Q0E=").build())
        .kubernetes_network_config(
            KubernetesNetworkConfigResponse::builder()
                .service_ipv4_cidr("10.100.0.0/16")
                .build(),
        )
        .build();
    Cluster::from_eks(&eks).unwrap()
}

fn instance() -> NodeInstance {
    serde_json::from_value(json!({
        "metadata": {"name": "private-ni", "labels": {
            "example.com/team": "platform", "kaptain.sh/nodepool": "workers",
            "kubernetes.io/arch": "amd64"
        }},
        "spec": {
            "templateRef": {"kind":"AWSNodeTemplate","name":"aws-default"},
            "requirements": [
                {"key":LABEL_INSTANCE_TYPE,"operator":"In","values":["c5.large","m5.large","m5.xlarge"]},
                {"key":LABEL_ZONE,"operator":"In","values":["us-east-1a"]},
                {"key":LABEL_CAPACITY_TYPE,"operator":"In","values":["on-demand"]}
            ],
            "taints": [{"key":"dedicated","value":"ci","effect":"NoSchedule"}],
            "startupTaints": [{"key":"init","effect":"NoExecute"}]
        }
    })).unwrap()
}

#[test]
fn user_scripts_are_separate_mime_parts() {
    let render = |script| cluster().user_data(&instance(), CapacityType::Spot, 29, Some(script));
    let decode =
        |script| String::from_utf8(STANDARD.decode(render(script).unwrap()).unwrap()).unwrap();
    let plain = decode("");
    assert!(plain.contains("\r\n\r\n--KAPTAIN\r\nContent-Type: application/node.eks.aws\r\n\r\n{"));
    assert!(plain.contains("kaptain.sh/capacity-type=spot"));
    assert!(plain.ends_with("}\r\n--KAPTAIN--\r\n"));
    let script = "#!/bin/bash\necho '{config} {boundary} {script_part}'";
    let mime = decode(script);
    assert!(mime.ends_with(&format!(
        "text/x-shellscript\r\n\r\n{script}\r\n--KAPTAIN--\r\n"
    )));
    assert!(render("#cloud-config").is_err());
    assert!(render("#!/bin/sh\n--KAPTAIN--").is_err());
}
