//! `S-STOP`: a read asked to stop ends promptly and cleanly, a following read of a partition that
//! never ends too, while it waits for data.

use std::collections::BTreeMap;
use std::num::NonZeroUsize;

use tokio_util::sync::CancellationToken;

use super::recording::{Budget, Held, record};
use super::{START_WINDOW, STOP_WINDOW, placed, plan};
use crate::catalog::{Catalog, StreamSpec};
use crate::cursor::Cursor;
use crate::sink::partition_channel;
use crate::source::{Partition, ReadRequest, Source};
use crate::state::{PartitionState, StreamState};
use crate::testing::{Outcome, Reason, Violation, bounded, bounded_call, timed};

/// What `S-STOP` passed on.
enum Stopped {
    /// Reads stopped, and reads following a partition that never ends stopped as they waited.
    Followed,
    /// Reads stopped alone: no stream plans a partition that never ends, so no read follows one.
    Unfollowed,
}

impl Stopped {
    /// What a pass on this is noted with: that no following read was stopped, where none was.
    fn note(&self) -> Option<Reason> {
        match self {
            Self::Followed => None,
            Self::Unfollowed => Some(Reason::new(UNFOLLOWED)),
        }
    }
}

/// The note of a pass on reads stopped alone, which says what was not checked.
const UNFOLLOWED: &str = "unfollowed: no stream plans an unbounded partition, so no read \
                          following one was asked to stop";

/// `S-STOP`'s outcome, and the note of a pass on reads stopped alone.
pub(super) async fn stopped(
    source: &dyn Source,
    catalog: &Catalog,
    budget: &Budget,
) -> (Outcome, Option<Reason>) {
    // Boxed, as each clause that reads is: its reads' state would otherwise weigh on every
    // certification's future.
    match timed(Box::pin(stops_are_prompt(source, catalog, budget))).await {
        Ok(stopped) => (Outcome::Passed, stopped.note()),
        Err(violation) => (violation.outcome(), None),
    }
}

async fn stops_are_prompt(
    source: &dyn Source,
    catalog: &Catalog,
    budget: &Budget,
) -> Result<Stopped, Violation> {
    let mut stopped = Stopped::Unfollowed;
    for stream in catalog.iter() {
        for (partition, start) in plan(source, stream.name()).await? {
            let (sink, feed) = partition_channel(NonZeroUsize::MIN);
            feed.stop();
            let request = ReadRequest::new(stream.name().clone(), partition.clone(), start);
            let what = format!(
                "a stopped read of {} partition {}",
                stream.name(),
                partition.id()
            );
            bounded(&what, source.read(request, sink))
                .await?
                .map_err(|error| Violation::from(format!("{what}: {error}")))?;
        }
        let (unbounded, _starts) = unbounded(source, stream, budget).await?;
        for (partition, start) in unbounded {
            stops_following(source, stream, &partition, start).await?;
            stopped = Stopped::Followed;
        }
    }
    Ok(stopped)
}

/// The unbounded partitions of `stream`, with where their phase starts them, the cursors among
/// them charged to `budget` as what is returned beside them: those of its first phase that has
/// any, reached as the engine reaches a phase, each partition of the ones before read to its end
/// and the stream planned again from where they ended.
async fn unbounded<'a>(
    source: &dyn Source,
    stream: &StreamSpec,
    budget: &'a Budget,
) -> Result<(Vec<(Partition, Option<Cursor>)>, Held<'a>), Violation> {
    let name = stream.name();
    let mut state = StreamState::default();
    // Where the partitions of the phase read last ended, which plans the next.
    let mut ends = Held::new(budget);
    for walked in 0..PHASES {
        let planned = bounded_call("plan", source.plan(name, &state)).await?;
        let phase = planned.phase.or(state.phase);
        if walked > 0 && phase == state.phase {
            break;
        }
        let placed = placed(&planned, &state);
        let unbounded: Vec<_> = placed
            .iter()
            .filter(|(partition, _)| partition.is_unbounded())
            .cloned()
            .collect();
        if !unbounded.is_empty() {
            return Ok((unbounded, ends));
        }
        let (mut ended, mut kept) = (BTreeMap::new(), Held::new(budget));
        for (partition, start) in placed {
            let read = record(source, (stream, &partition), start, budget).await?;
            let end = match (read.checkpoints().last(), read.tail().is_empty()) {
                (_, false) => Some(PartitionState::Done),
                (Some(last), true) => {
                    kept.cursor(last)?;
                    Some(PartitionState::Cursor(last.clone()))
                }
                (None, true) => None,
            };
            if let Some(end) = end {
                ended.insert(partition.id().clone(), end);
            }
        }
        state = StreamState {
            phase,
            partitions: ended,
            ..StreamState::default()
        };
        ends = kept;
    }
    Ok((Vec::new(), ends))
}

/// How many phases of a stream the clause reads to reach its unbounded partitions.
const PHASES: usize = 4;

/// How many of a following read's events are drained, at most, before it is asked to stop.
const DRAINED: usize = 10_000;

/// How long a following read's events are drained before it is asked to stop, if it never goes
/// quiet.
const FOLLOWED: std::time::Duration = std::time::Duration::from_secs(10);

/// A read following unbounded `partition` of `stream`, asked to stop once caught up, as its
/// quiet shows, ends within [`STOP_WINDOW`], cleanly: waiting for data, it hears the stop.
async fn stops_following(
    source: &dyn Source,
    stream: &StreamSpec,
    partition: &Partition,
    start: Option<Cursor>,
) -> Result<(), Violation> {
    let (sink, mut feed) = partition_channel(NonZeroUsize::new(64).expect("64 is non-zero"));
    let request = ReadRequest::new(stream.name().clone(), partition.clone(), start).following(true);
    let what = format!(
        "a following read of {} partition {} asked to stop",
        stream.name(),
        partition.id()
    );
    // Where the read outlives the stop window, it is given up on: dropped, and the clause failed.
    let gave_up = CancellationToken::new();
    let watch = async {
        let until = tokio::time::Instant::now() + FOLLOWED;
        for _ in 0..DRAINED {
            let deadline = until.min(tokio::time::Instant::now() + START_WINDOW);
            match tokio::time::timeout_at(deadline, feed.recv()).await {
                Ok(Some(_)) => {}
                Ok(None) => return true,
                Err(_) => break,
            }
        }
        feed.stop();
        let drained = async { while feed.recv().await.is_some() {} };
        let ended = tokio::time::timeout(STOP_WINDOW, drained).await.is_ok();
        if !ended {
            gave_up.cancel();
        }
        ended
    };
    let read = async {
        tokio::select! {
            biased;
            () = gave_up.cancelled() => None,
            read = source.read(request, sink) => Some(read),
        }
    };
    match tokio::join!(read, watch) {
        (Some(read), true) => read.map_err(|error| Violation::from(format!("{what}: {error}"))),
        _ => Err(Violation::from(format!(
            "{what} did not end within {STOP_WINDOW:?} of the stop"
        ))),
    }
}
