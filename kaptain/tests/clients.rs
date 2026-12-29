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

//! Opt-in checks for configured external credentials; no resources are created.

use std::error::Error;
use std::time::Duration;

use kaptain::AWSProvider;
use kaptain_api::aws::v1alpha1::AWSNodeTemplate;

#[tokio::test]
#[ignore = "requires AWS credentials with EC2, public SSM parameter, and IAM read permissions"]
async fn aws_clients_make_authenticated_read_only_requests() -> Result<(), Box<dyn Error>> {
    tokio::time::timeout(Duration::from_secs(60), async {
        let provider = AWSProvider::load().await?;
        let zones = provider.ec2().describe_availability_zones().send().await?;
        assert!(!zones.availability_zones().is_empty());
        let parameter = provider
            .ssm()
            .get_parameter()
            .name("/aws/service/global-infrastructure/regions/us-east-2/longName")
            .send()
            .await?;
        assert!(parameter.parameter().and_then(|p| p.value()).is_some());
        provider
            .iam()
            .list_instance_profiles()
            .max_items(1)
            .send()
            .await?;
        Ok::<(), Box<dyn Error>>(())
    })
    .await?
}

#[tokio::test]
#[ignore = "requires a kubeconfig or an in-cluster ServiceAccount"]
async fn kubernetes_client_creates_cluster_scoped_cr_handles() -> Result<(), Box<dyn Error>> {
    let client = kube::Client::try_default().await?;
    let _templates = kube::Api::<AWSNodeTemplate>::all(client);
    Ok(())
}
