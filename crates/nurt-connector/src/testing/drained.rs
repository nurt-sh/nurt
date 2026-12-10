//! A read run to its end in a connector's own test, and what it sent.

#[cfg(test)]
mod tests;

use arrow_array::RecordBatch;
use serde::de::DeserializeOwned;

use super::limits::CALL_TIMEOUT;
use crate::error::{ConnectorError, Result};
use crate::sink::{PartitionFeed, PartitionSink, Push, SourceEvent};
use crate::source::{ReadRequest, Source};

/// What a read sent, in order, and what it came to, as [`drain`] runs one.
#[derive(Debug)]
pub struct Drained {
    /// What the read came to.
    pub ended: Result<()>,
    /// Each event the read sent, in order.
    pub events: Vec<SourceEvent>,
}

/// What a read pushed, and each checkpoint it sent, its cursor decoded, where it came among them.
#[derive(Clone, Debug, PartialEq)]
pub struct Pushed<C> {
    /// Each push, in order.
    pub pushes: Vec<Push>,
    /// Each checkpoint, in order.
    pub checkpoints: Vec<Checkpointed<C>>,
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

/// Runs `request`, a read of `source`, to its end through `channel`, taking each event the read
/// sends as it sends it: what it sent, and what it came to.
///
/// `channel` is the sink the read sends to, as the test made it, within lowered limits
/// ([`PartitionSink::within`]) or excluding columns, and the feed it sends to, such as
/// [`partition_channel`](crate::partition_channel) gives.
///
/// ```no_run
/// # async fn example(source: &dyn nurt_connector::Source) {
/// use std::num::NonZeroUsize;
///
/// use nurt_connector::testing::drain;
/// use nurt_connector::{Partition, ReadRequest, StreamName, partition_channel};
///
/// let stream = StreamName::new("orders").expect("a stream name");
/// let request = ReadRequest::new(stream, Partition::single(), None);
/// let drained = drain(source, request, partition_channel(NonZeroUsize::MIN)).await;
/// assert!(drained.ended.is_ok());
/// let pushed = drained.pushed::<u64>(1);
/// assert!(pushed.ends_at_checkpoint(), "an incremental read lands its last rows");
/// # }
/// ```
///
/// # Panics
///
/// Where the read does not end within 30 seconds, as one that follows its partition does not
/// until it is asked to stop: the test fails rather than hang. On tokio's paused clock the 30
/// seconds pass at once while the read waits on what that clock does not, as a database server.
pub async fn drain(
    source: &dyn Source,
    request: ReadRequest,
    (sink, mut feed): (PartitionSink, PartitionFeed),
) -> Drained {
    let taken = async move {
        let mut events = Vec::new();
        while let Some(event) = feed.recv().await {
            events.push(event);
        }
        events
    };
    let reading = async { tokio::join!(source.read(request, sink), taken) };
    let (ended, events) = tokio::time::timeout(CALL_TIMEOUT, reading)
        .await
        .unwrap_or_else(|_| {
            panic!(
                "the read did not end within {CALL_TIMEOUT:?}: one that follows its partition \
                 ends once it is asked to stop"
            )
        });
    Drained { ended, events }
}

impl Drained {
    /// What the read pushed, and each checkpoint it sent, its cursor decoded as a `C` of format
    /// `version`, whatever the read came to; its signals, a replan or how far it is behind, are
    /// the [`events`](Self::events)' alone.
    ///
    /// # Panics
    ///
    /// Where a checkpoint's cursor is of another format, or does not decode as a `C`.
    #[track_caller]
    pub fn pushed<C: DeserializeOwned>(&self, version: u16) -> Pushed<C> {
        let mut pushed = Pushed {
            pushes: Vec::new(),
            checkpoints: Vec::new(),
        };
        for event in &self.events {
            match event {
                SourceEvent::Push(push) => pushed.pushes.push(push.clone()),
                SourceEvent::Checkpoint { cursor, .. } => {
                    let cursor = cursor.decode(version).unwrap_or_else(|error| {
                        panic!("a checkpoint's cursor, decoded as format {version}: {error}")
                    });
                    let after = pushed.pushes.len();
                    pushed.checkpoints.push(Checkpointed { after, cursor });
                }
                SourceEvent::Replan | SourceEvent::Behind { .. } => {}
            }
        }
        pushed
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

impl<C> Pushed<C> {
    /// The batch of each Arrow and change push, in order; a JSON push holds none.
    pub fn batches(&self) -> impl Iterator<Item = &RecordBatch> {
        self.pushes.iter().filter_map(|push| match push {
            Push::Arrow(batch) | Push::Changes(batch) => Some(batch),
            Push::Json(_) => None,
        })
    }

    /// Whether the read ended at a checkpoint, pushing nothing after its last, or pushing
    /// nothing at all: it leaves its partition at that cursor, or where it started, to be read
    /// from there again, rather than finished ([`ReadStream::read`](crate::ReadStream::read)).
    pub fn ends_at_checkpoint(&self) -> bool {
        self.checkpoints
            .last()
            .map_or(self.pushes.is_empty(), |last| {
                last.after == self.pushes.len()
            })
    }
}
