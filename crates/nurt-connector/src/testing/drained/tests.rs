use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{Int64Array, RecordBatch};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use super::{Checkpointed, drain};
use crate::catalog::StreamSpec;
use crate::cursor::Cursor;
use crate::emitter::Emitter;
use crate::error::{ConnectorError, ConnectorErrorKind, Result};
use crate::id::{PartitionId, StreamName};
use crate::sink::{Push, SourceEvent, partition_channel};
use crate::source::{
    Partition, ReadRequest, ReadStream, Source, SourceConnector, Streams, source_factory,
};
use crate::spec::ConnectContext;

/// Numbers from a read's cursor up to `end`, a batch of each, checkpointed before each but the
/// first; a read is refused past `end`, fails once it pushed `failing`, and pushes JSON where
/// `json`, or follows where `follows`, waiting for more once caught up.
#[derive(Deserialize, JsonSchema)]
struct Config {
    end: i64,
    #[serde(default)]
    failing: Option<i64>,
    #[serde(default)]
    json: bool,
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
            if config.json {
                out.rows(&[serde_json::json!({ "n": n })]).await?;
            } else {
                let column = Arc::new(Int64Array::from(vec![n]));
                let batch = RecordBatch::try_from_iter([("n", column as _)]).unwrap();
                out.batch(batch).await?;
            }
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
    let drained = drain(
        &*source,
        from(Some(1)),
        partition_channel(NonZeroUsize::MIN),
    )
    .await;
    assert!(drained.ended.is_ok());
    let pushed = drained.pushed::<Next>(1);
    assert_eq!(held(pushed.batches()), [1, 2, 3]);
    let at = |after, next| Checkpointed {
        after,
        cursor: Next { next },
    };
    assert_eq!(pushed.checkpoints, [at(1, 2), at(2, 3)]);
    assert!(
        !pushed.ends_at_checkpoint(),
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
async fn a_read_that_fails_keeps_what_it_sent_before_beside_its_error() {
    let source = numbers(serde_json::json!({ "end": 4, "failing": 2 })).await;
    let drained = drain(&*source, from(None), partition_channel(NonZeroUsize::MIN)).await;
    let error = drained.ended.as_ref().unwrap_err();
    assert_eq!(error.kind(), ConnectorErrorKind::Transient);
    let pushed = drained.pushed::<Next>(1);
    assert_eq!(held(pushed.batches()), [0, 1, 2]);
    assert_eq!(pushed.checkpoints.len(), 2);
}

#[tokio::test]
async fn a_read_refused_before_it_sends_anything_gives_its_error() {
    let source = numbers(serde_json::json!({ "end": 4 })).await;
    let drained = drain(
        &*source,
        from(Some(9)),
        partition_channel(NonZeroUsize::MIN),
    )
    .await;
    assert_eq!(drained.refused().code(), Some(crate::CURSOR_UNISSUED));
}

#[tokio::test]
#[should_panic(expected = "sent 1 event before it was refused")]
async fn a_read_that_sent_something_is_not_refused() {
    let source = numbers(serde_json::json!({ "end": 4, "failing": 0 })).await;
    let drained = drain(&*source, from(None), partition_channel(NonZeroUsize::MIN)).await;
    drained.refused();
}

#[tokio::test]
#[should_panic(expected = "the read ended well")]
async fn a_read_that_ended_well_is_not_refused() {
    let source = numbers(serde_json::json!({ "end": 0 })).await;
    let drained = drain(&*source, from(None), partition_channel(NonZeroUsize::MIN)).await;
    drained.refused();
}

#[tokio::test]
async fn a_read_ending_at_a_checkpoint_says_so_and_one_of_nothing_does_too() {
    let source = numbers(serde_json::json!({ "end": 2 })).await;
    let (sink, feed) = partition_channel(NonZeroUsize::MIN);
    let drained = drain(&*source, from(Some(2)), (sink, feed)).await;
    let pushed = drained.pushed::<Next>(1);
    assert!(pushed.pushes.is_empty() && pushed.ends_at_checkpoint());
    let mut events = drained.events;
    let cursor = Cursor::encode(1, &Next { next: 2 }).unwrap();
    events.push(SourceEvent::Checkpoint {
        cursor,
        answers: None,
    });
    let drained = super::Drained {
        ended: Ok(()),
        events,
    };
    let pushed = drained.pushed::<Next>(1);
    assert_eq!(
        pushed.checkpoints,
        [Checkpointed {
            after: 0,
            cursor: Next { next: 2 }
        }]
    );
    assert!(pushed.ends_at_checkpoint());
}

#[tokio::test]
async fn a_json_push_is_kept_and_holds_no_batch() {
    let source = numbers(serde_json::json!({ "end": 2, "json": true })).await;
    let drained = drain(&*source, from(None), partition_channel(NonZeroUsize::MIN)).await;
    let pushed = drained.pushed::<Next>(1);
    assert_eq!(pushed.pushes.len(), 2);
    assert!(
        pushed
            .pushes
            .iter()
            .all(|push| matches!(push, Push::Json(_)))
    );
    assert_eq!(pushed.batches().count(), 0);
}

#[tokio::test]
#[should_panic(expected = "cursor is format 1")]
async fn a_cursor_of_another_format_is_no_cursor_decoded() {
    let source = numbers(serde_json::json!({ "end": 3 })).await;
    let drained = drain(&*source, from(None), partition_channel(NonZeroUsize::MIN)).await;
    drained.pushed::<Next>(2);
}

#[tokio::test(start_paused = true)]
#[should_panic(expected = "did not end within")]
async fn a_read_that_never_ends_fails_its_test_rather_than_hang_it() {
    let source = numbers(serde_json::json!({ "end": 1, "follows": true })).await;
    let request = from(None).following(true);
    let (sink, feed) = partition_channel(NonZeroUsize::MIN);
    tokio::time::timeout(
        Duration::from_secs(3600),
        drain(&*source, request, (sink, feed)),
    )
    .await
    .unwrap();
}
