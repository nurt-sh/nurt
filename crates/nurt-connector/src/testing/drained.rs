//! A read run to its end in a connector's own test, and what it sent.

#[cfg(test)]
mod tests;

use std::num::NonZeroUsize;
use std::time::Duration;

use arrow_array::RecordBatch;
use nurt_wire::Limits;
use serde::de::DeserializeOwned;

use super::limits::DRAIN_TIMEOUT;
use crate::error::{ConnectorError, Result};
use crate::sink::{Push, SourceEvent, partition_channel};
use crate::source::{ReadRequest, Source};

/// Events a drained read's channel holds before the read waits for one to be taken.
const EVENTS: NonZeroUsize = NonZeroUsize::new(16).expect("sixteen is not zero");

/// A read to run to its end in a connector's own test, as the engine runs one in its process:
/// [`new`](Self::new) makes it, [`within`](Self::within) lowers its limits and
/// [`with_timeout`](Self::with_timeout) bounds its wait, and [`run`](Self::run) runs it.
///
/// A builder rather than a function for each knob: the common read is one call, and a test
/// names only what it changes.
///
/// ```no_run
/// # async fn example(source: &dyn nurt_connector::Source) {
/// use nurt_connector::testing::{Drain, PartitionEnd};
/// use nurt_connector::{Partition, ReadRequest, StreamName};
///
/// let stream = StreamName::new("orders").expect("a stream name");
/// let request = ReadRequest::new(stream, Partition::single(), None);
/// let drained = Drain::new(request).run(source).await;
/// assert!(drained.ended.is_ok());
/// let emitted = drained.emitted::<u64>(1);
/// assert_eq!(
///     emitted.end(),
///     PartitionEnd::AtCheckpoint,
///     "an incremental read lands its last rows"
/// );
/// # }
/// ```
#[derive(Debug)]
#[must_use]
pub struct Drain {
    request: ReadRequest,
    limits: Limits,
    timeout: Duration,
}

impl Drain {
    /// A drain of the read `request` asks for, within the protocol's own limits and
    /// [`DRAIN_TIMEOUT`]: each batch it pushes is projected without the request's excluded
    /// columns, as the engine projects one.
    pub fn new(request: ReadRequest) -> Self {
        Self {
            request,
            limits: Limits::default(),
            timeout: DRAIN_TIMEOUT,
        }
    }

    /// This drain, its read held to `limits`, as a host that lowered them holds it
    /// ([`PartitionSink::within`](crate::PartitionSink::within)).
    pub fn within(mut self, limits: Limits) -> Self {
        self.limits = limits;
        self
    }

    /// This drain, failing its test once its read has taken longer than `timeout`, in place of
    /// [`DRAIN_TIMEOUT`].
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Runs the read of `source` to its end, taking each event it sends as it sends it: what it
    /// sent, and what it came to.
    ///
    /// # Panics
    ///
    /// Where the read does not end within its timeout, as one that follows its partition does
    /// not until it is asked to stop: the test fails rather than hang. On tokio's paused clock
    /// the timeout passes at once while the read waits on what that clock does not, as a
    /// database server.
    pub async fn run(self, source: &dyn Source) -> Drained {
        let Self {
            request,
            limits,
            timeout,
        } = self;
        let (sink, mut feed) = partition_channel(EVENTS);
        let sink = sink.excluding(request.exclude.clone()).within(limits);
        let taken = async move {
            let mut events = Vec::new();
            while let Some(event) = feed.recv().await {
                events.push(event);
            }
            events
        };
        let reading = async { tokio::join!(source.read(request, sink), taken) };
        let (ended, events) = tokio::time::timeout(timeout, reading)
            .await
            .unwrap_or_else(|_| {
                panic!(
                    "the read did not end within {timeout:?}: one that follows its partition \
                     ends once it is asked to stop"
                )
            });
        Drained { ended, events }
    }
}

/// What a read sent, in order, and what it came to, as a [`Drain`] runs one.
#[derive(Debug)]
#[non_exhaustive]
pub struct Drained {
    /// What the read came to.
    pub ended: Result<()>,
    /// Each event the read sent, in order.
    pub events: Vec<SourceEvent>,
}

/// What a read sent through its [`Emitter`](crate::Emitter): each push, and each checkpoint, its
/// cursor decoded, where it came among them.
///
/// It is what a read emitted rather than what it pushed alone, since it holds its checkpoints
/// too, and what the engine is told rather than what landed, which a commit decides.
#[derive(Clone, Debug, PartialEq)]
pub struct Emitted<C> {
    /// Each push, in order.
    pub pushes: Vec<Push>,
    /// Each checkpoint, in order.
    pub checkpoints: Vec<Checkpointed<C>>,
}

/// How a read leaves its partition, as the engine records it once the read ends
/// ([`ReadStream::read`](crate::ReadStream::read)).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PartitionEnd {
    /// It pushed rows after its last checkpoint, or rows and no checkpoint at all: the engine
    /// records the partition done and reads it no more.
    ///
    /// A read of a partition that never ends that is not full is the exception: those rows are
    /// not sealed, the next read reads them again from its last checkpoint, and one that sent no
    /// checkpoint at all fails `checkpoint_missing`.
    Finished,
    /// It sent a checkpoint and pushed nothing after it: the partition is left at that cursor,
    /// and the next plan that names it reads it from there.
    AtCheckpoint,
    /// It pushed nothing and sent no checkpoint: the partition is left where the read started,
    /// at the cursor it was given or at its beginning.
    Unmoved,
}

/// A checkpoint a read sent: its cursor, decoded, and how many of the read's pushes came before
/// it.
#[derive(Clone, Debug, PartialEq)]
pub struct Checkpointed<C> {
    /// How many of the read's pushes came before it, of which it seals those after the
    /// checkpoint before it.
    pub after: usize,
    /// Its cursor, decoded.
    pub cursor: C,
}

impl Drained {
    /// What the read emitted, which ended well, each checkpoint's cursor decoded as a `C` of
    /// format `version`; its signals, a replan or how far it is behind, are the
    /// [`events`](Self::events)' alone.
    ///
    /// A read that failed fails the test here, which [`failed`](Self::failed) takes apart.
    ///
    /// # Panics
    ///
    /// Where the read failed, saying its error, or a checkpoint's cursor is of another format, or
    /// does not decode as a `C`.
    #[track_caller]
    pub fn emitted<C: DeserializeOwned>(&self, version: u16) -> Emitted<C> {
        if let Err(error) = &self.ended {
            panic!("the read failed: {error}");
        }
        self.collected(version)
    }

    /// The error the read failed with, and what it emitted before, as
    /// [`emitted`](Self::emitted) gives it.
    ///
    /// # Panics
    ///
    /// Where the read ended well, and as `emitted` panics.
    #[track_caller]
    pub fn failed<C: DeserializeOwned>(self, version: u16) -> (ConnectorError, Emitted<C>) {
        let emitted = self.collected(version);
        match self.ended {
            Err(error) => (error, emitted),
            Ok(()) => panic!("the read ended well, and failed with nothing"),
        }
    }

    /// What the read emitted, whatever it came to, its cursors decoded as
    /// [`emitted`](Self::emitted) decodes them.
    #[track_caller]
    fn collected<C: DeserializeOwned>(&self, version: u16) -> Emitted<C> {
        let mut emitted = Emitted {
            pushes: Vec::new(),
            checkpoints: Vec::new(),
        };
        for event in &self.events {
            match event {
                SourceEvent::Push(push) => emitted.pushes.push(push.clone()),
                SourceEvent::Checkpoint { cursor, .. } => {
                    let cursor = cursor.decode(version).unwrap_or_else(|error| {
                        panic!("a checkpoint's cursor, decoded as format {version}: {error}")
                    });
                    let after = emitted.pushes.len();
                    emitted.checkpoints.push(Checkpointed { after, cursor });
                }
                SourceEvent::Replan | SourceEvent::Behind { .. } => {}
            }
        }
        emitted
    }

    /// The error the read was refused with, having sent nothing, as a read refuses a cursor it
    /// cannot have issued.
    ///
    /// # Panics
    ///
    /// Where the read sent anything, or ended well.
    #[track_caller]
    pub fn refused(self) -> ConnectorError {
        let sent = self.events.len();
        let events = if sent == 1 { "event" } else { "events" };
        assert!(
            sent == 0,
            "the read sent {sent} {events} before it was refused: {:?}",
            self.events
        );
        match self.ended {
            Err(error) => error,
            Ok(()) => panic!("the read ended well, and was refused nothing"),
        }
    }
}

impl<C> Emitted<C> {
    /// The batch of each Arrow and change push, in order; a JSON push holds none.
    pub fn batches(&self) -> impl Iterator<Item = &RecordBatch> {
        self.pushes.iter().filter_map(|push| match push {
            Push::Arrow(batch) | Push::Changes(batch) => Some(batch),
            Push::Json(_) => None,
        })
    }

    /// How the read leaves its partition, as the engine records it once the read ends.
    pub fn end(&self) -> PartitionEnd {
        match self.checkpoints.last() {
            Some(last) if last.after == self.pushes.len() => PartitionEnd::AtCheckpoint,
            None if self.pushes.is_empty() => PartitionEnd::Unmoved,
            Some(_) | None => PartitionEnd::Finished,
        }
    }
}
