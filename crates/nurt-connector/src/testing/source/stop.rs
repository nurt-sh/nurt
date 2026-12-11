//! `S-STOP`: a read asked to stop ends promptly and cleanly, a following read of a partition that
//! never ends too, while it waits for data.

use std::collections::BTreeMap;
use std::num::NonZeroUsize;

use tokio_util::sync::CancellationToken;

use super::recording::{Budget, Held, record};
use super::{START_WINDOW, STOP_WINDOW, placed, plan, starts};
use crate::catalog::{Catalog, ReadMode, StreamSpec};
use crate::cursor::Cursor;
use crate::sink::partition_channel;
use crate::source::{Partition, ReadRequest, Source};
use crate::state::{PartitionState, StreamState};
use crate::testing::{Outcome, Reason, Violation, bounded, bounded_call, timed_by};

/// What `S-STOP` passed on.
enum Stopped {
    /// Reads stopped, and reads following a partition that never ends stopped as they waited.
    Followed,
    /// Reads stopped alone: no partition that never ends was reached in the phases read, so no
    /// read follows one.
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
const UNFOLLOWED: &str = "unfollowed: no unbounded partition was reached in the phases read, so \
                          no following read was asked to stop";

/// `S-STOP`'s outcome, and the note of a pass on reads stopped alone.
pub(super) async fn stopped(
    source: &dyn Source,
    catalog: &Catalog,
    budget: &Budget,
) -> (Outcome, Option<Reason>) {
    // Boxed, as each clause that reads is: its reads' state would otherwise weigh on every
    // certification's future.
    let stopping = Box::pin(stops_are_prompt(source, catalog, budget));
    match timed_by(budget.clause_time(), stopping).await {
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
        let placed = plan(source, stream.name()).await?;
        let _starts = starts(&placed, &StreamState::default(), budget)?;
        for (partition, start) in placed {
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

/// The unbounded partitions of `stream`, with where their phase starts them, those cursors
/// charged to `budget` as what is returned beside them: those of its first phase that has any,
/// reached as the engine reaches a phase, each partition of the ones before read to its end and
/// the stream planned again from where they ended.
///
/// A phase of a stream not read as changes that is its last, as planning again from every
/// partition of it done shows, is not read: no phase follows it to reach. A change stream's phase
/// is read whatever that plan names, as the engine reaches its next: a source may end each of its
/// partitions at a cursor, as a snapshot whose ends carry where its changes start does, and so
/// plan only from those the phase that follows, the phase most worth following.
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
        if placed.iter().any(|(partition, _)| partition.is_unbounded()) {
            let unbounded = placed
                .into_iter()
                .filter(|(partition, _)| partition.is_unbounded());
            let unbounded: Vec<_> = unbounded.collect();
            // Their starts outlive the ends dropped here, so none is held by those.
            drop(ends);
            let held = starts(&unbounded, &StreamState::default(), budget)?;
            return Ok((unbounded, held));
        }
        let _starts = starts(&placed, &state, budget)?;
        if !stream.supports(ReadMode::Cdc) && last(source, stream, &placed, phase).await {
            break;
        }
        let (mut ended, mut kept) = (BTreeMap::new(), Held::new(budget));
        for (partition, start) in placed {
            let read = record(source, (stream, &partition), start, budget).await?;
            let end = match (read.checkpoints().last(), read.tail().is_empty()) {
                (_, false) => Some(PartitionState::Done),
                (Some(last), true) => Some(PartitionState::Cursor(last.clone())),
                (None, true) => None,
            };
            drop(read);
            if let Some(PartitionState::Cursor(cursor)) = &end {
                kept.keep(cursor)?;
            }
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

/// Whether `placed`, the partitions of `phase`, are `stream`'s last: planned again from every
/// one of them done, as the engine records a partition read to its end, the stream names no other
/// phase and no partition that never ends.
///
/// A plan that fails so says nothing: the phase is read.
async fn last(
    source: &dyn Source,
    stream: &StreamSpec,
    placed: &[(Partition, Option<Cursor>)],
    phase: Option<u16>,
) -> bool {
    let done = placed
        .iter()
        .map(|(partition, _)| (partition.id().clone(), PartitionState::Done))
        .collect();
    let state = StreamState {
        phase,
        partitions: done,
        ..StreamState::default()
    };
    match bounded_call("plan", source.plan(stream.name(), &state)).await {
        Ok(again) => {
            let unbounded = again.partitions.iter().any(Partition::is_unbounded);
            again.phase.or(phase) == phase && !unbounded
        }
        Err(_) => false,
    }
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
