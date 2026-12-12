//! What a run marks in state of a stream whose source cannot read again what it acknowledged,
//! which a reset reads rather than asking the source.

use std::sync::Arc;

use nurt_connector::{
    Destination, OpenContext, PipelineId, PipelineState, ReadMode, Source, StreamName,
};
use nurt_engine::RunStatus;

use crate::support::destinations::recording;
use crate::support::script::{Script, ScriptStream};
use crate::support::{commit_every, engine, memory, pipeline, stream};

/// A stream of one partition of ten rows, as the script `name`, whose source can read it again
/// where `replayable`.
async fn events(name: &str, replayable: bool) -> Arc<dyn Source> {
    let mut events = ScriptStream::new("events", 1, 10, 2);
    events.replayable = replayable;
    Script::new(vec![events]).connect(name).await.1
}

/// The state `destination` holds for pipeline `name`.
async fn state(destination: &dyn Destination, name: &str) -> PipelineState {
    let context = OpenContext {
        pipeline: PipelineId::parse(name).expect("a valid pipeline"),
    };
    let opened = destination.open(&context).await.expect("it opens");
    PipelineState::from_records(&opened.state).expect("the state reads")
}

#[tokio::test(start_paused = true)]
async fn a_stream_whose_source_cannot_read_again_is_marked_before_or_with_its_first_position() {
    let (destination, sent) = recording(memory("unreplayable_marked").await);
    let plan = pipeline("marked", [stream("events").read(ReadMode::Incremental)]);
    let source = events("unreplayable_marked", false).await;
    let outcome = engine(commit_every(2)).run(plan, source, destination).await;
    assert_eq!(
        outcome.report.status,
        RunStatus::Succeeded,
        "{:?}",
        outcome.error
    );
    let name = StreamName::new("events").expect("a valid stream");
    let sent = sent.lock();
    assert!(sent.len() > 1, "{} commits", sent.len());
    let mut state = PipelineState::default();
    for meta in sent.iter() {
        for change in &meta.state_delta {
            state.apply(change).expect("the engine's own change");
        }
        if state.streams.contains_key(&name) {
            assert!(
                state.unreplayable.contains(&name),
                "{:?} records where the stream's reads stand, unmarked",
                meta.key
            );
        }
    }
    assert!(state.unreplayable.contains(&name));
}

#[tokio::test(start_paused = true)]
async fn a_run_unmarks_a_stream_once_its_source_can_read_it_again() {
    let store = "unreplayable_unmarked";
    let plan = || pipeline("unmarked", [stream("events").read(ReadMode::Incremental)]);
    let name = StreamName::new("events").expect("a valid stream");
    // The second run reads nothing new: its one commit carries the mark's deletion alone.
    for (script, replayable) in [("unmarked_forgets", false), ("unmarked_replays", true)] {
        let outcome = engine(commit_every(4))
            .run(
                plan(),
                events(script, replayable).await,
                memory(store).await,
            )
            .await;
        assert_eq!(
            outcome.report.status,
            RunStatus::Succeeded,
            "{replayable}: {:?}",
            outcome.error
        );
        let marked = state(memory(store).await.as_ref(), "unmarked").await;
        assert_eq!(
            marked.unreplayable.contains(&name),
            !replayable,
            "{marked:?}"
        );
    }
}
