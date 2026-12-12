use std::sync::Arc;
use std::time::Duration;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{Int64Array, RecordBatch};
use nurt_wire::Limits;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use super::{Checkpointed, Drain, Drained, PartitionEnd};
use crate::catalog::StreamSpec;
use crate::cursor::Cursor;
use crate::emitter::Emitter;
use crate::error::{ConnectorError, ConnectorErrorKind, Result};
use crate::exclusion::Exclusion;
use crate::id::{PartitionId, StreamName};
use crate::sink::{Push, SourceEvent};
use crate::source::{
    Partition, ReadRequest, ReadStream, Source, SourceConnector, Streams, source_factory,
};
use crate::spec::ConnectContext;

/// How a read of the numbers pushes them.
#[derive(Clone, Copy, Default, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
enum Pushing {
    /// A batch of each, of the columns `n` and `note`.
    #[default]
    Batches,
    /// A change batch of each.
    Changes,
    /// A JSON row of each.
    Json,
    /// A batch of each holding the rows a batch may hold by the read's limits, in place of the
    /// number.
    Limits,
}

/// Numbers from a read's cursor up to `end`, pushed as `pushing` says, checkpointed before each
/// but the first; a read is refused past `end`, fails once it pushed `failing`, and follows where
/// `follows`, waiting for more once caught up.
#[derive(Deserialize, JsonSchema)]
struct Config {
    end: i64,
    #[serde(default)]
    pushing: Pushing,
    #[serde(default)]
    failing: Option<i64>,
    #[serde(default)]
    follows: bool,
}

struct Numbers(Config);

impl SourceConnector for Numbers {
    const ID: &'static str = "io.test.numbers";
    const VERSION: &'static str = "0.0.1";
    type Config = Config;

    async fn connect(config: Config, _: &ConnectContext) -> Result<Self> {
        Ok(Self(config))
    }

    async fn check(&self) -> Result<()> {
        Ok(())
    }

    fn streams(&self) -> Streams<Self> {
        Streams::new().with(Counting)
    }
}

/// Where a read of the numbers resumes.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
struct Next {
    next: i64,
}

struct Counting;

impl ReadStream<Numbers> for Counting {
    type Cursor = Next;

    fn spec(&self) -> StreamSpec {
        StreamSpec::new(StreamName::new("numbers").unwrap())
    }

    async fn read(
        &self,
        source: &Numbers,
        _: &Partition,
        cursor: Next,
        out: &mut Emitter<Next>,
    ) -> Result<()> {
        let config = &source.0;
        if cursor.next > config.end {
            return Err(ConnectorError::cursor_unissued("past the numbers' end"));
        }
        for n in cursor.next..config.end {
            if n > cursor.next {
                out.checkpoint(&Next { next: n }).await?;
                out.replan().await?;
            }
            pushed(out, config.pushing, n).await?;
            if config.failing == Some(n) {
                return Err(ConnectorError::transient("the numbers' server went away"));
            }
        }
        if config.follows {
            out.stopped().await;
        }
        Ok(())
    }
}

/// Pushes `n` to `out` as `pushing` says.
async fn pushed(out: &mut Emitter<Next>, pushing: Pushing, n: i64) -> Result<()> {
    let value = match pushing {
        Pushing::Json => return out.rows(&[serde_json::json!({ "n": n })]).await,
        Pushing::Limits => i64::try_from(out.limits().batch_rows).unwrap(),
        Pushing::Batches | Pushing::Changes => n,
    };
    let numbers = Arc::new(Int64Array::from(vec![value]));
    let notes = Arc::new(Int64Array::from(vec![-value]));
    let batch = RecordBatch::try_from_iter([("n", numbers as _), ("note", notes as _)]).unwrap();
    match pushing {
        Pushing::Changes => out.changes(batch).await,
        _ => out.batch(batch).await,
    }
}

async fn numbers(config: serde_json::Value) -> Box<dyn Source> {
    source_factory::<Numbers>()
        .connect(config, ConnectContext::new())
        .await
        .unwrap()
}

/// A read of the numbers from `next`, from their start where none.
fn from(next: Option<i64>) -> ReadRequest {
    let cursor = next.map(|next| Cursor::encode(1, &Next { next }).unwrap());
    let partition = Partition::new(PartitionId::whole());
    ReadRequest::new(StreamName::new("numbers").unwrap(), partition, cursor)
}

/// The numbers `batches` hold, in order.
fn held<'a>(batches: impl IntoIterator<Item = &'a RecordBatch>) -> Vec<i64> {
    let mut held = Vec::new();
    for batch in batches {
        held.extend(batch.column(0).as_primitive::<Int64Type>().values().iter());
    }
    held
}

#[tokio::test]
async fn a_drained_read_keeps_its_pushes_and_its_checkpoints_decoded_where_they_came() {
    let source = numbers(serde_json::json!({ "end": 4 })).await;
    let drained = Drain::new(from(Some(1))).run(&*source).await;
    assert!(drained.ended.is_ok());
    let emitted = drained.emitted::<Next>(1);
    assert_eq!(held(emitted.batches()), [1, 2, 3]);
    let at = |after, next| Checkpointed {
        after,
        cursor: Next { next },
    };
    assert_eq!(emitted.checkpoints, [at(1, 2), at(2, 3)]);
    let end = emitted.end();
    assert_eq!(
        end,
        PartitionEnd::Finished,
        "a push follows the last checkpoint"
    );
    let replans = drained
        .events
        .iter()
        .filter(|event| matches!(event, SourceEvent::Replan))
        .count();
    assert_eq!(replans, 2, "every event is kept, a signal among them");
}

#[tokio::test]
async fn a_read_that_fails_gives_its_error_beside_what_it_emitted_before() {
    let source = numbers(serde_json::json!({ "end": 4, "failing": 2 })).await;
    let drained = Drain::new(from(None)).run(&*source).await;
    let (error, emitted) = drained.failed::<Next>(1);
    assert_eq!(error.kind(), ConnectorErrorKind::Transient);
    assert_eq!(held(emitted.batches()), [0, 1, 2]);
    assert_eq!(emitted.checkpoints.len(), 2);
}

#[tokio::test]
#[should_panic(expected = "the read failed: the numbers' server went away")]
async fn a_read_that_failed_fails_the_test_that_takes_what_it_emitted() {
    let source = numbers(serde_json::json!({ "end": 4, "failing": 2 })).await;
    Drain::new(from(None))
        .run(&*source)
        .await
        .emitted::<Next>(1);
}

#[tokio::test]
#[should_panic(expected = "the read ended well")]
async fn a_read_that_ended_well_has_no_failure_to_give() {
    let source = numbers(serde_json::json!({ "end": 2 })).await;
    Drain::new(from(None)).run(&*source).await.failed::<Next>(1);
}

#[tokio::test]
async fn a_read_refused_before_it_sends_anything_gives_its_error() {
    let source = numbers(serde_json::json!({ "end": 4 })).await;
    let drained = Drain::new(from(Some(9))).run(&*source).await;
    assert_eq!(
        drained.refused().code(),
        Some(crate::codes::CURSOR_UNISSUED)
    );
}

#[tokio::test]
#[should_panic(expected = "sent 1 event before it was refused")]
async fn a_read_that_sent_something_is_not_refused() {
    let source = numbers(serde_json::json!({ "end": 4, "failing": 0 })).await;
    Drain::new(from(None)).run(&*source).await.refused();
}

#[tokio::test]
#[should_panic(expected = "the read ended well")]
async fn a_read_that_ended_well_is_not_refused() {
    let source = numbers(serde_json::json!({ "end": 0 })).await;
    Drain::new(from(None)).run(&*source).await.refused();
}

#[tokio::test]
async fn a_read_s_end_is_the_engine_s_finished_at_a_checkpoint_or_unmoved() {
    let source = numbers(serde_json::json!({ "end": 2 })).await;
    let nothing = Drain::new(from(Some(2))).run(&*source).await;
    assert_eq!(nothing.emitted::<Next>(1).end(), PartitionEnd::Unmoved);
    let unsealed = Drain::new(from(Some(1))).run(&*source).await;
    let emitted = unsealed.emitted::<Next>(1);
    assert!(emitted.checkpoints.is_empty() && emitted.pushes.len() == 1);
    assert_eq!(
        emitted.end(),
        PartitionEnd::Finished,
        "pushes and no checkpoint"
    );
    let mut events = unsealed.events;
    let cursor = Cursor::encode(1, &Next { next: 2 }).unwrap();
    events.push(SourceEvent::Checkpoint {
        cursor: cursor.clone(),
        answers: None,
    });
    let sealed = Drained {
        ended: Ok(()),
        events,
    };
    let emitted = sealed.emitted::<Next>(1);
    let at = Checkpointed {
        after: 1,
        cursor: Next { next: 2 },
    };
    assert_eq!(emitted.checkpoints, [at]);
    assert_eq!(emitted.end(), PartitionEnd::AtCheckpoint);
    let checkpointed = Drained {
        ended: Ok(()),
        events: vec![SourceEvent::Checkpoint {
            cursor,
            answers: None,
        }],
    };
    let emitted = checkpointed.emitted::<Next>(1);
    assert_eq!(
        emitted.end(),
        PartitionEnd::AtCheckpoint,
        "a checkpoint and no push"
    );
}

#[tokio::test]
async fn a_json_push_is_kept_and_holds_no_batch() {
    let source = numbers(serde_json::json!({ "end": 2, "pushing": "json" })).await;
    let emitted = Drain::new(from(None))
        .run(&*source)
        .await
        .emitted::<Next>(1);
    assert_eq!(emitted.pushes.len(), 2);
    assert!(
        emitted
            .pushes
            .iter()
            .all(|push| matches!(push, Push::Json(_)))
    );
    assert_eq!(emitted.batches().count(), 0);
}

#[tokio::test]
async fn a_change_push_s_batch_is_among_the_batches() {
    let source = numbers(serde_json::json!({ "end": 2, "pushing": "changes" })).await;
    let emitted = Drain::new(from(None))
        .run(&*source)
        .await
        .emitted::<Next>(1);
    assert!(
        emitted
            .pushes
            .iter()
            .all(|push| matches!(push, Push::Changes(_)))
    );
    assert_eq!(held(emitted.batches()), [0, 1]);
}

#[tokio::test]
async fn a_drained_read_meets_the_limits_it_is_held_to_and_projects_its_exclusion() {
    let source = numbers(serde_json::json!({ "end": 1, "pushing": "limits" })).await;
    let lowered = Limits {
        batch_rows: 1024,
        ..Limits::default()
    };
    let request = from(None).excluding(Exclusion::new(["note"]));
    let emitted = Drain::new(request)
        .within(lowered)
        .run(&*source)
        .await
        .emitted::<Next>(1);
    assert_eq!(
        held(emitted.batches()),
        [1024],
        "the read met the lowered limits"
    );
    let names: Vec<String> = emitted
        .batches()
        .flat_map(|batch| {
            batch
                .schema()
                .fields()
                .iter()
                .map(|field| field.name().clone())
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(names, ["n"], "the request's exclusion projects the batch");
    let unlowered = Drain::new(from(None))
        .run(&*source)
        .await
        .emitted::<Next>(1);
    let rows = i64::try_from(Limits::default().batch_rows).unwrap();
    assert_eq!(held(unlowered.batches()), [rows]);
}

#[tokio::test]
#[should_panic(expected = "cursor is format 1")]
async fn a_cursor_of_another_format_is_no_cursor_decoded() {
    let source = numbers(serde_json::json!({ "end": 3 })).await;
    Drain::new(from(None))
        .run(&*source)
        .await
        .emitted::<Next>(2);
}

#[tokio::test(start_paused = true)]
#[should_panic(expected = "did not end within 30s")]
async fn a_read_that_never_ends_fails_its_test_rather_than_hang_it() {
    let source = numbers(serde_json::json!({ "end": 1, "follows": true })).await;
    Drain::new(from(None).following(true)).run(&*source).await;
}

#[tokio::test(start_paused = true)]
#[should_panic(expected = "did not end within 5s")]
async fn a_drain_s_timeout_is_its_own_where_it_sets_one() {
    let source = numbers(serde_json::json!({ "end": 1, "follows": true })).await;
    let following = Drain::new(from(None).following(true));
    following
        .with_timeout(Duration::from_secs(5))
        .run(&*source)
        .await;
}
