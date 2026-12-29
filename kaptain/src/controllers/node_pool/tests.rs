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

use futures_util::{FutureExt, StreamExt, stream};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::Condition;
use kaptain_api::aws::v1alpha1::AWSNodeTemplate;
use kube::runtime::{
    WatchStreamExt, reflector,
    watcher::{self, Event},
};

use super::*;

const KIND: &str = "AWSNodeTemplate";

fn pool() -> NodePool {
    let mut pool: NodePool = serde_saphyr::from_str(sample!("nodepool.yaml")).unwrap();
    pool.metadata.generation = Some(3);
    pool
}

fn template() -> AWSNodeTemplate {
    template_with_readiness(1, STATUS_TRUE)
}

fn template_with_readiness(generation: i64, state: &str) -> AWSNodeTemplate {
    let mut template: AWSNodeTemplate =
        serde_saphyr::from_str(sample!("awsnodetemplate.yaml")).unwrap();
    template.metadata.generation = Some(generation);
    set_ready(
        &mut template.status.get_or_insert_default().conditions,
        state,
        String::new(),
        generation,
        &Time(k8s_openapi::jiff::Timestamp::from_second(1).unwrap()),
    );
    template
}

fn condition<'a>(status: &'a NodePoolStatus, kind: &str) -> &'a Condition {
    status
        .conditions
        .iter()
        .find(|c| c.type_ == kind)
        .unwrap_or_else(|| panic!("missing condition {kind}"))
}

fn named_template(name: &str) -> AWSNodeTemplate {
    let mut template = template();
    template.metadata.name = Some(name.into());
    template
}

fn referencing_pool(name: &str, kind: &str, template: &str) -> NodePool {
    let mut pool = pool();
    pool.metadata.name = Some(name.into());
    pool.spec.template_ref.kind = kind.into();
    pool.spec.template_ref.name = template.into();
    pool
}

#[test]
fn template_events_target_only_pools_referencing_the_same_group_kind_and_name() {
    let (store, mut writer) = reflector::store();
    let mut other_group = referencing_pool("pool-e", KIND, "shared");
    other_group.spec.template_ref.group = "other.example.com".into();
    for pool in [
        other_group,
        referencing_pool("pool-a", KIND, "shared"),
        referencing_pool("pool-b", KIND, "shared"),
        referencing_pool("pool-c", KIND, "other"),
        referencing_pool("pool-d", "OtherTemplate", "shared"),
    ] {
        writer.apply_watcher_event(&Event::Apply(pool));
    }
    let mut names: Vec<_> = referencing_pools(&store, &named_template("shared"))
        .into_iter()
        .map(|pool| pool.name)
        .collect();
    names.sort();
    assert_eq!(names, ["pool-a", "pool-b"]);
    assert!(referencing_pools(&store, &named_template("unused")).is_empty());
}

#[test]
fn template_events_follow_reference_changes_and_pool_removal() {
    let (store, mut writer) = reflector::store();
    let original = referencing_pool("pool", KIND, "old");
    writer.apply_watcher_event(&Event::Apply(original));
    let updated = referencing_pool("pool", KIND, "new");
    writer.apply_watcher_event(&Event::Apply(updated.clone()));

    assert!(referencing_pools(&store, &named_template("old")).is_empty());
    assert_eq!(
        referencing_pools(&store, &named_template("new")),
        [ObjectRef::new("pool")]
    );

    writer.apply_watcher_event(&Event::Delete(updated));
    assert!(referencing_pools(&store, &named_template("new")).is_empty());
}

fn template_store() -> (
    SharedStore<AWSNodeTemplate>,
    reflector::store::Writer<AWSNodeTemplate>,
) {
    let (templates, mut writer) = reflector::store();
    writer.apply_watcher_event(&Event::Init);
    writer.apply_watcher_event(&Event::InitDone);
    (SharedStore::track(templates).0, writer)
}

#[tokio::test(start_paused = true)]
async fn an_unsynced_store_never_reports_a_missing_template() {
    let pool = pool();
    let (templates, _writer) = reflector::store::<AWSNodeTemplate>();
    let (templates, _observe) = SharedStore::track(templates);
    let mut resolution = std::pin::pin!(resolve_template(&pool, &templates));
    assert!(futures_util::poll!(&mut resolution).is_pending());
    let start = tokio::time::Instant::now();
    let (status, action) = resolution.await;
    assert_eq!(start.elapsed(), RETRY_INTERVAL);
    let resolved = condition(&status, TEMPLATE_REF_RESOLVED);
    assert_eq!(resolved.status, "Unknown");
    assert_eq!(resolved.reason, "ResolutionFailed");
    assert_eq!(condition(&status, READY).status, "Unknown");
    assert_eq!(action, Action::requeue(RETRY_INTERVAL));
}

#[tokio::test]
async fn resolves_template_with_stable_status() {
    let (templates, mut writer) = template_store();
    writer.apply_watcher_event(&Event::Apply(template()));
    let mut pool = pool();
    let (status, action) = resolve_template(&pool, &templates).await;
    assert_eq!(action, Action::requeue(REFRESH_INTERVAL));
    assert_eq!(status.observed_generation, Some(3));
    assert_eq!(status.conditions.len(), 2);
    for kind in ["TemplateRefResolved", "Ready"] {
        let current = condition(&status, kind);
        assert_eq!(current.status, "True");
        assert_eq!(current.reason, kind);
        assert_eq!(current.observed_generation, Some(3));
    }

    pool.status = Some(status.clone());
    let (unchanged, _) = resolve_template(&pool, &templates).await;
    assert_eq!(unchanged, status);
}

#[tokio::test]
async fn readiness_follows_the_current_template_generation() {
    let (templates, mut writer) = template_store();
    let mut pool = pool();
    let mut template = template();
    writer.apply_watcher_event(&Event::Apply(template.clone()));
    pool.status = Some(resolve_template(&pool, &templates).await.0);

    template.metadata.generation = Some(2);
    writer.apply_watcher_event(&Event::Apply(template));
    let (stale, _) = resolve_template(&pool, &templates).await;
    assert_eq!(condition(&stale, TEMPLATE_REF_RESOLVED).status, "True");
    assert_eq!(condition(&stale, READY).status, "Unknown");
    assert_eq!(condition(&stale, READY).reason, "ReconcilingDependents");
    pool.status = Some(stale);

    let updated = template_with_readiness(2, STATUS_TRUE);
    writer.apply_watcher_event(&Event::Apply(updated));
    let (recovered, _) = resolve_template(&pool, &templates).await;
    assert_eq!(condition(&recovered, READY).status, "True");
}

#[tokio::test]
async fn unsupported_group_or_kind_ignores_a_cached_template_with_the_same_name() {
    let (templates, mut writer) = template_store();
    writer.apply_watcher_event(&Event::Apply(template()));
    for (group, kind) in [
        ("other.example.com", KIND),
        ("aws.kaptain.sh", "OtherTemplate"),
    ] {
        let mut pool = pool();
        pool.spec.template_ref.group = group.into();
        pool.spec.template_ref.kind = kind.into();
        let (status, action) = resolve_template(&pool, &templates).await;
        assert_eq!(action, Action::await_change());
        let resolved = condition(&status, TEMPLATE_REF_RESOLVED);
        assert_eq!(resolved.status, "False");
        assert_eq!(resolved.reason, "UnsupportedGroupKind");
        assert!(resolved.message.contains(&format!("{group}/{kind}")));
        assert_eq!(condition(&status, READY).status, "False");
    }
}

#[tokio::test]
async fn missing_and_deleting_templates_retry_until_replaced() {
    let mut pool = pool();
    let (templates, mut writer) = template_store();
    let (missing, action) = resolve_template(&pool, &templates).await;
    assert_eq!(action, Action::requeue(RETRY_INTERVAL));
    let resolved = condition(&missing, TEMPLATE_REF_RESOLVED);
    assert_eq!(resolved.status, "False");
    assert_eq!(resolved.reason, "TemplateNotFound");
    let transition = resolved.last_transition_time.clone();

    let mut deleting = template();
    deleting.metadata.deletion_timestamp =
        Some(Time(k8s_openapi::jiff::Timestamp::from_second(1).unwrap()));
    writer.apply_watcher_event(&Event::Apply(deleting));
    pool.status = Some(missing);
    let (status, action) = resolve_template(&pool, &templates).await;
    assert_eq!(action, Action::requeue(RETRY_INTERVAL));
    let resolved = condition(&status, TEMPLATE_REF_RESOLVED);
    assert_eq!(resolved.reason, "TemplateDeleting");
    assert_eq!(resolved.status, "False");
    assert_eq!(resolved.last_transition_time, transition);
    assert_eq!(condition(&status, READY).status, "False");

    pool.status = Some(status);
    writer.apply_watcher_event(&Event::Apply(template()));
    let (recovered, _) = resolve_template(&pool, &templates).await;
    assert_eq!(condition(&recovered, READY).status, "True");
    assert_eq!(condition(&recovered, TEMPLATE_REF_RESOLVED).status, "True");
}

#[tokio::test]
async fn changing_the_reference_replaces_stale_success_and_preserves_other_conditions() {
    let mut pool = pool();
    let (templates, mut writer) = template_store();
    writer.apply_watcher_event(&Event::Apply(template()));
    let (mut status, _) = resolve_template(&pool, &templates).await;
    let mut other = condition(&status, TEMPLATE_REF_RESOLVED).clone();
    other.type_ = "OtherCondition".into();
    status.conditions.insert(0, other.clone());
    pool.status = Some(status);
    pool.metadata.generation = Some(4);
    pool.spec.template_ref.name = "missing".into();
    let (status, action) = resolve_template(&pool, &templates).await;

    assert_eq!(action, Action::requeue(RETRY_INTERVAL));
    assert_eq!(status.observed_generation, Some(4));
    assert_eq!(status.conditions.len(), 3);
    for (kind, reason) in [
        (TEMPLATE_REF_RESOLVED, "TemplateNotFound"),
        (READY, "UnhealthyDependents"),
    ] {
        let current = condition(&status, kind);
        assert_eq!(current.observed_generation, Some(4));
        assert_eq!(current.status, "False");
        assert_eq!(current.reason, reason);
    }
    assert!(status.conditions.contains(&other));
}

#[tokio::test]
async fn a_not_ready_template_resolves_until_deleted() {
    let template = template_with_readiness(1, STATUS_FALSE);
    let pool = pool();
    let (store, writer) = reflector::store();
    let (templates, observe) = SharedStore::track(store);
    let input = stream::iter([
        Ok(Event::Init),
        Ok(Event::InitDone),
        Ok(Event::Apply(template.clone())),
        Ok(Event::Delete(template)),
    ]);
    let mut source = std::pin::pin!(reflector(writer, input).inspect(observe).touched_objects());
    for expected in ["TemplateRefResolved", "TemplateNotFound"] {
        assert_eq!(
            source.next().await.unwrap().unwrap().name_any(),
            pool.spec.template_ref.name
        );
        let (status, _) = resolve_template(&pool, &templates).await;
        assert_eq!(condition(&status, TEMPLATE_REF_RESOLVED).reason, expected);
        assert_eq!(condition(&status, READY).status, "False");
    }
}

#[tokio::test]
async fn watch_failure_recovery_and_empty_relist_each_requeue_pools() {
    let pool = pool();
    let (store, writer) = reflector::store();
    let (templates, observe) = SharedStore::track(store);
    let mut resyncs = std::pin::pin!(templates.resyncs());
    let input = stream::iter([
        Ok(Event::Init),
        Ok(Event::InitApply(template())),
        Ok(Event::InitDone),
        Err(watcher::Error::NoResourceVersion),
        Ok(Event::Apply(template())),
        Ok(Event::Init),
        Ok(Event::InitDone),
    ]);
    let mut source = std::pin::pin!(reflector(writer, input).inspect(observe));
    for _ in 0..3 {
        source.next().await.unwrap().unwrap();
    }
    let (status, _) = resolve_template(&pool, &templates).await;
    assert_eq!(condition(&status, TEMPLATE_REF_RESOLVED).status, "True");
    assert!(resyncs.next().now_or_never().is_none());

    assert!(source.next().await.unwrap().is_err());
    assert_eq!(resyncs.next().now_or_never(), Some(Some(())));
    let (status, action) = resolve_template(&pool, &templates).await;
    assert_eq!(condition(&status, TEMPLATE_REF_RESOLVED).status, "Unknown");
    assert_eq!(condition(&status, READY).status, "Unknown");
    assert_eq!(action, Action::requeue(RETRY_INTERVAL));

    source.next().await.unwrap().unwrap();
    assert_eq!(resyncs.next().now_or_never(), Some(Some(())));
    let (status, _) = resolve_template(&pool, &templates).await;
    assert_eq!(condition(&status, TEMPLATE_REF_RESOLVED).status, "True");

    source.next().await.unwrap().unwrap();
    source.next().await.unwrap().unwrap();
    assert_eq!(resyncs.next().now_or_never(), Some(Some(())));
    let (status, _) = resolve_template(&pool, &templates).await;
    assert_eq!(
        condition(&status, TEMPLATE_REF_RESOLVED).reason,
        "TemplateNotFound"
    );
}
