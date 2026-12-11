//! A namespaced stream whose tables state records under its shown name, one segment: its loads
//! are refused, and those of a stream of no namespace of that name, until a reset of it with its
//! tables drops them; then it loads from its beginning into a table of its own.

use std::sync::Arc;

use nurt_connector::{
    CommitKey, CommitMeta, OpenContext, PipelineId, SegmentSet, Source, StateChange, StateRecord,
    StreamName, TablePath,
};
use nurt_connector_reference::tables;
use nurt_engine::{Nested, ResetScope, RunStatus, SchemaSettings, StreamPlan, codes};
use serde_json::{Value, json};

use crate::support::{commit_every, engine, memory, memory_source, pipeline, published_ids};

/// The stream `items` of the namespace `shop`, shown as `shop.items`.
fn items() -> StreamName {
    StreamName::with_namespace("shop", "items").expect("a valid stream")
}

/// The stream of no namespace shown as `shop.items` is.
fn dotted() -> StreamName {
    StreamName::new("shop.items").expect("a valid stream")
}

/// Rows `ids`, each with an array of two tags.
fn rows(ids: std::ops::Range<i64>) -> Value {
    ids.map(|id| json!({ "id": id, "tags": [format!("{id}a"), format!("{id}b")] }))
        .collect()
}

/// `stream`, normalized, so its array `tags` lands in a child table.
fn normalized(stream: StreamName) -> StreamPlan {
    StreamPlan::new(stream).schema(SchemaSettings::new().nested(Nested::normalize()))
}

/// The memory source offering `stream`, of a namespace or none, with `rows`.
async fn source(stream: &StreamName, rows: Value) -> Arc<dyn Source> {
    let config = match stream.namespace() {
        Some(namespace) => json!({
            "streams": {},
            "namespaces": { namespace: { stream.name(): rows } },
        }),
        None => json!({ "streams": { stream.name(): rows } }),
    };
    memory_source(config).await
}

/// Loads `stream` with `rows` into `store` as pipeline `store`, and the run's outcome.
async fn load(store: &str, stream: StreamName, rows: Value) -> nurt_engine::RunOutcome {
    let source = source(&stream, rows).await;
    engine(commit_every(16))
        .run(
            pipeline(store, [normalized(stream)]),
            source,
            memory(store).await,
        )
        .await
}

/// Rewrites the state of pipeline `store` in `store` as a build that gave a namespace no level of
/// its own recorded `shop.items` of namespace `shop`: its reads under its identity, its tables
/// under its shown name, `["shop.items"]`, as the stream of no namespace `shop.items` recorded
/// them.
async fn recorded_before_namespaces(store: &str) {
    let destination = memory(store).await;
    let context = OpenContext {
        pipeline: PipelineId::parse(store).expect("a valid pipeline id"),
    };
    let mut opened = destination.open(&context).await.expect("the open succeeds");
    let (plain, namespaced) = (
        r#"{"namespace":null,"name":"shop.items"}"#,
        r#"{"namespace":"shop","name":"items"}"#,
    );
    let mut state_delta = Vec::new();
    for record in &opened.state {
        let value = std::str::from_utf8(&record.value).expect("a record is text");
        if !record.key.contains(plain) && !value.contains(plain) {
            continue;
        }
        state_delta.push(StateChange::Delete(record.key.clone()));
        state_delta.push(StateChange::Put(StateRecord {
            key: record.key.replace(plain, namespaced),
            value: value.replace(plain, namespaced).into_bytes().into(),
        }));
    }
    assert!(!state_delta.is_empty(), "the stream's reads are recorded");
    let meta = CommitMeta {
        key: CommitKey {
            epoch: opened.epoch,
            seq: 1,
        },
        after: opened.landed.as_ref().map(|landed| landed.key),
        segments: SegmentSet::new(),
        abandoned: SegmentSet::new(),
        state_delta,
        finish_generations: Vec::new(),
        child_tables: Vec::new(),
        drop_tables: Vec::new(),
    };
    opened
        .session
        .commit(&meta)
        .await
        .expect("the rewrite commits");
    opened.session.close().await.expect("the session closes");
}

/// Asserts that `outcome` failed, refused as `table_path_superseded`, loading nothing.
fn superseded(outcome: &nurt_engine::RunOutcome) {
    assert_eq!(outcome.report.status, RunStatus::Failed);
    let error = outcome.error.as_ref().expect("the run fails");
    assert_eq!(
        error.code(),
        Some(codes::TABLE_PATH_SUPERSEDED),
        "{error:?}"
    );
    assert_eq!(outcome.report.rows, 0, "nothing loaded");
}

#[tokio::test(start_paused = true)]
async fn a_stream_recorded_under_its_shown_name_is_refused_until_reset_with_its_tables() {
    let store = "superseded";
    let first = load(store, dotted(), rows(0..3)).await;
    assert_eq!(
        first.report.status,
        RunStatus::Succeeded,
        "{:?}",
        first.error
    );
    recorded_before_namespaces(store).await;
    let before = ["shop_items", "shop_items__tags"];
    assert_eq!(tables(store), before);
    superseded(&load(store, items(), rows(0..5)).await);
    // The stream of no namespace shown alike would take the tables over.
    superseded(&load(store, dotted(), rows(0..5)).await);
    assert_eq!(tables(store), before, "no table is made or changed");
    assert_eq!(published_ids(store, "shop_items"), [0, 1, 2]);
    // A reset of its positions alone leaves the tables, which a load would strand.
    let positions = engine(commit_every(16))
        .reset_streams(
            store,
            &[items()],
            ResetScope::Positions,
            source(&items(), rows(0..5)).await,
            memory(store).await,
        )
        .await
        .expect("the reset commits");
    assert!(positions.dropped.is_empty());
    superseded(&load(store, items(), rows(0..5)).await);
    let report = engine(commit_every(16))
        .reset_streams(
            store,
            &[items()],
            ResetScope::Tables,
            source(&items(), rows(0..5)).await,
            memory(store).await,
        )
        .await
        .expect("the reset commits");
    let dropped = [
        TablePath::new(["shop.items"]).expect("a valid path"),
        TablePath::new(["shop.items", "tags"]).expect("a valid path"),
    ];
    assert_eq!(report.dropped, dropped);
    assert!(tables(store).is_empty(), "{:?}", tables(store));
    let reloaded = load(store, items(), rows(0..5)).await;
    assert_eq!(
        reloaded.report.status,
        RunStatus::Succeeded,
        "{:?}",
        reloaded.error
    );
    assert_eq!(published_ids(store, "shop__items"), [0, 1, 2, 3, 4]);
    assert_eq!(tables(store), ["shop__items", "shop__items__tags"]);
}
