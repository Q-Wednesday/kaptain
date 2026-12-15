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

use kube::core::{ObjectMeta, PartialObjectMetaExt, Status};

use super::*;

const KIND: &str = "AWSNodeTemplate";

fn pool() -> NodePool {
    let mut pool: NodePool =
        serde_saphyr::from_str(include_str!("../../../../config/samples/nodepool.yaml")).unwrap();
    pool.metadata.generation = Some(3);
    pool
}

async fn found() -> kube::Result<Option<PartialObjectMeta>> {
    Ok(Some(ObjectMeta::default().into_response_partial()))
}

#[tokio::test]
async fn resolves_metadata_without_readiness_and_skips_unchanged_status() {
    let mut pool = pool();
    let (status, action) = resolve_template(&pool, KIND, found()).await;
    assert_eq!(action, Action::requeue(REFRESH_INTERVAL));
    assert_eq!(status.observed_generation, Some(3));
    assert_eq!(status.conditions.len(), 1);
    let condition = &status.conditions[0];
    assert_eq!(condition.type_, "TemplateRefResolved");
    assert_eq!(condition.status, "True");
    assert_eq!(condition.reason, "Resolved");
    assert_eq!(condition.observed_generation, Some(3));

    pool.status = Some(status.clone());
    let (unchanged, _) = resolve_template(&pool, KIND, found()).await;
    assert_eq!(unchanged, status);
}

#[tokio::test]
async fn unsupported_kind_waits_for_a_spec_change_without_reading_a_template() {
    let mut pool = pool();
    pool.spec.template_ref.kind = "OtherTemplate".into();
    let (status, action) = resolve_template(&pool, KIND, async {
        panic!("unexpected template lookup");
    })
    .await;
    assert_eq!(action, Action::await_change());
    assert_eq!(status.conditions[0].status, "False");
    assert_eq!(status.conditions[0].reason, "UnsupportedKind");
}

#[tokio::test]
async fn missing_and_deleting_templates_retry_until_replaced() {
    let mut pool = pool();
    let (missing, action) = resolve_template(&pool, KIND, async { Ok(None) }).await;
    assert_eq!(action, Action::requeue(RETRY_INTERVAL));
    assert_eq!(missing.conditions[0].status, "False");
    assert_eq!(missing.conditions[0].reason, "TemplateNotFound");

    let deleting = ObjectMeta {
        deletion_timestamp: Some(Time(k8s_openapi::jiff::Timestamp::from_second(1).unwrap())),
        ..Default::default()
    };
    pool.status = Some(missing);
    let (status, action) = resolve_template(&pool, KIND, async {
        Ok(Some(deleting.into_response_partial()))
    })
    .await;
    assert_eq!(action, Action::requeue(RETRY_INTERVAL));
    assert_eq!(status.conditions[0].reason, "TemplateDeleting");
    assert_eq!(status.conditions[0].status, "False");
    assert_eq!(
        status.conditions[0].last_transition_time,
        pool.status.as_ref().unwrap().conditions[0].last_transition_time
    );

    pool.status = Some(status);
    let (recovered, _) = resolve_template(&pool, KIND, found()).await;
    assert_eq!(recovered.conditions.len(), 1);
    assert_eq!(recovered.conditions[0].status, "True");
}

#[tokio::test]
async fn failed_lookup_replaces_stale_success_and_preserves_other_conditions() {
    let mut pool = pool();
    let (mut status, _) = resolve_template(&pool, KIND, found()).await;
    let mut other = status.conditions[0].clone();
    other.type_ = "OtherCondition".into();
    status.conditions.push(other.clone());
    pool.status = Some(status);
    pool.metadata.generation = Some(4);
    let (status, action) = resolve_template(&pool, KIND, async {
        Err(kube::Error::Api(
            Status::failure("unavailable", "ServiceUnavailable").boxed(),
        ))
    })
    .await;

    assert_eq!(action, Action::requeue(RETRY_INTERVAL));
    assert_eq!(status.observed_generation, Some(4));
    assert_eq!(status.conditions.len(), 2);
    assert_eq!(status.conditions[0].observed_generation, Some(4));
    assert_eq!(status.conditions[0].status, "Unknown");
    assert_eq!(status.conditions[0].reason, "ResolutionFailed");
    assert_eq!(status.conditions[1], other);
}
