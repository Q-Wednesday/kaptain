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
use kaptain_api::v1alpha1::AWSNodeTemplate;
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
    serde_saphyr::from_str(sample!("awsnodetemplate.yaml")).unwrap()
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
fn template_events_target_only_pools_referencing_the_same_kind_and_name() {
    let (store, mut writer) = reflector::store();
    for pool in [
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
    assert_eq!(status.conditions[0].status, "Unknown");
    assert_eq!(status.conditions[0].reason, "ResolutionFailed");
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
    assert_eq!(status.conditions.len(), 1);
    let condition = &status.conditions[0];
    assert_eq!(condition.type_, "TemplateRefResolved");
    assert_eq!(condition.status, "True");
    assert_eq!(condition.reason, "Resolved");
    assert_eq!(condition.observed_generation, Some(3));

    pool.status = Some(status.clone());
    let (unchanged, _) = resolve_template(&pool, &templates).await;
    assert_eq!(unchanged, status);
}

#[tokio::test]
async fn unsupported_kind_ignores_a_cached_template_with_the_same_name() {
    let (templates, mut writer) = template_store();
    writer.apply_watcher_event(&Event::Apply(template()));
    let mut pool = pool();
    pool.spec.template_ref.kind = "OtherTemplate".into();
    let (status, action) = resolve_template(&pool, &templates).await;
    assert_eq!(action, Action::await_change());
    assert_eq!(status.conditions[0].status, "False");
    assert_eq!(status.conditions[0].reason, "UnsupportedKind");
}

#[tokio::test]
async fn missing_and_deleting_templates_retry_until_replaced() {
    let mut pool = pool();
    let (templates, mut writer) = template_store();
    let (missing, action) = resolve_template(&pool, &templates).await;
    assert_eq!(action, Action::requeue(RETRY_INTERVAL));
    assert_eq!(missing.conditions[0].status, "False");
    assert_eq!(missing.conditions[0].reason, "TemplateNotFound");

    let mut deleting = template();
    deleting.metadata.deletion_timestamp =
        Some(Time(k8s_openapi::jiff::Timestamp::from_second(1).unwrap()));
    writer.apply_watcher_event(&Event::Apply(deleting));
    pool.status = Some(missing);
    let (status, action) = resolve_template(&pool, &templates).await;
    assert_eq!(action, Action::requeue(RETRY_INTERVAL));
    assert_eq!(status.conditions[0].reason, "TemplateDeleting");
    assert_eq!(status.conditions[0].status, "False");
    assert_eq!(
        status.conditions[0].last_transition_time,
        pool.status.as_ref().unwrap().conditions[0].last_transition_time
    );

    pool.status = Some(status);
    writer.apply_watcher_event(&Event::Apply(template()));
    let (recovered, _) = resolve_template(&pool, &templates).await;
    assert_eq!(recovered.conditions.len(), 1);
    assert_eq!(recovered.conditions[0].status, "True");
}

#[tokio::test]
async fn changing_the_reference_replaces_stale_success_and_preserves_other_conditions() {
    let mut pool = pool();
    let (templates, mut writer) = template_store();
    writer.apply_watcher_event(&Event::Apply(template()));
    let (mut status, _) = resolve_template(&pool, &templates).await;
    let mut other = status.conditions[0].clone();
    other.type_ = "OtherCondition".into();
    status.conditions.push(other.clone());
    pool.status = Some(status);
    pool.metadata.generation = Some(4);
    pool.spec.template_ref.name = "missing".into();
    let (status, action) = resolve_template(&pool, &templates).await;

    assert_eq!(action, Action::requeue(RETRY_INTERVAL));
    assert_eq!(status.observed_generation, Some(4));
    assert_eq!(status.conditions.len(), 2);
    assert_eq!(status.conditions[0].observed_generation, Some(4));
    assert_eq!(status.conditions[0].status, "False");
    assert_eq!(status.conditions[0].reason, "TemplateNotFound");
    assert_eq!(status.conditions[1], other);
}

#[tokio::test]
async fn a_not_ready_template_resolves_until_deleted() {
    let mut template = template();
    set_condition(
        &mut template.status.get_or_insert_default().conditions,
        "Ready",
        "False",
        "DependenciesNotReady",
        String::new(),
        1,
        &Time(k8s_openapi::jiff::Timestamp::from_second(1).unwrap()),
    );
    let pool = pool();
    let (store, writer) = reflector::store_shared(1);
    let mut events = writer.subscribe().unwrap();
    let (templates, observe) = SharedStore::track(store);
    let input = stream::iter([
        Ok(Event::Init),
        Ok(Event::InitDone),
        Ok(Event::Apply(template.clone())),
        Ok(Event::Delete(template)),
    ]);
    let mut source = std::pin::pin!(reflector(writer, input).inspect(observe).touched_objects());
    for expected in ["Resolved", "TemplateNotFound"] {
        source.next().await.unwrap().unwrap();
        assert_eq!(
            events.next().await.unwrap().name_any(),
            pool.spec.template_ref.name
        );
        assert_eq!(
            resolve_template(&pool, &templates).await.0.conditions[0].reason,
            expected
        );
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
    assert_eq!(
        resolve_template(&pool, &templates).await.0.conditions[0].status,
        "True"
    );
    assert!(resyncs.next().now_or_never().is_none());

    assert!(source.next().await.unwrap().is_err());
    assert_eq!(resyncs.next().now_or_never(), Some(Some(())));
    let (status, action) = resolve_template(&pool, &templates).await;
    assert_eq!(status.conditions[0].status, "Unknown");
    assert_eq!(action, Action::requeue(RETRY_INTERVAL));

    source.next().await.unwrap().unwrap();
    assert_eq!(resyncs.next().now_or_never(), Some(Some(())));
    assert_eq!(
        resolve_template(&pool, &templates).await.0.conditions[0].status,
        "True"
    );

    source.next().await.unwrap().unwrap();
    source.next().await.unwrap().unwrap();
    assert_eq!(resyncs.next().now_or_never(), Some(Some(())));
    assert_eq!(
        resolve_template(&pool, &templates).await.0.conditions[0].reason,
        "TemplateNotFound"
    );
}
