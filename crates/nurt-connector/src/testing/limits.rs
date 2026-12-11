//! Every limit certification keeps: what it waits, holds, renders and reports of a connector.

use std::time::Duration;

use crate::sink::{BRIDGED_EVENTS, SERVED_EVENTS};

/// How long any single connector call may take during certification.
pub(super) const CALL_TIMEOUT: Duration = Duration::from_secs(30);

/// How long a read a [`Drain`](super::Drain) runs may take, unless the drain sets its own
/// ([`Drain::with_timeout`](super::Drain::with_timeout)): one that takes longer fails its test
/// rather than hang it.
pub const DRAIN_TIMEOUT: Duration = Duration::from_secs(30);

/// The longest one clause takes, all its calls together: one that takes longer fails, rather
/// than hold the certification, whichever of its awaits never ends.
pub(super) const CLAUSE_TIMEOUT: Duration = Duration::from_secs(600);

/// Bytes of UTF-8 a [`Reason`](super::Reason) holds at most, its mark of a cut included.
pub const REASON_BYTES: usize = 2048;

/// How many rows a reason shows of the rows a connector sent, before it only counts them.
pub(super) const SHOWN_ROWS: usize = 8;

/// Events a read may send after a clause raises a barrier during it, before its source can have
/// seen the barrier, through nurt's own serving end and a host that grants back a frame at a
/// time, besides the pieces its pushes are cut into: what the ends hold, the serving end's queue
/// and a Python source's bridge.
///
/// In this process a read sends fewer, and nothing is cut. A served read's pushes are cut to the
/// limits its connection agreed, and the clause bounds what their pieces add on the read itself.
pub const BARRIER_SLACK: usize = HELD_AT_ENDS + SERVED_EVENTS.get() + BRIDGED;

/// Events the ends of a served read hold once a clause takes the push it raises a barrier at:
/// the next, in the clause's channel of one; the next again, which the host is forwarding; an
/// event whose frame is in flight, funded by the credit the host granted just before it sent
/// the barrier; an event the serving end takes once that frame has gone; and an event the source
/// is sending into the serving end's queue.
const HELD_AT_ENDS: usize = 5;

/// Events a Python source's bridge holds ahead of its read: its channel's, and the push its
/// generator is making.
const BRIDGED: usize = BRIDGED_EVENTS.get() + 1;

/// How many of a partition's checkpoints a resume is checked from, spread over its whole read.
pub(super) const RESUME_SAMPLES: usize = 5;

/// How many times what it holds at once a source clause reads in all, never given back: as much
/// as `S-RESUME` reads of a stream it holds whole, read once and again from each checkpoint it
/// samples.
///
/// A source that sends more leaves the clause unobserved, read no further, rather than read on
/// until a time bound fails it.
pub(super) const READ_TIMES: usize = RESUME_SAMPLES + 1;

/// Rows a clause reads of one table a destination published, at most: a clause publishes tens,
/// and a read-back of more fails it before any row is expanded.
pub(super) const PUBLISHED_ROWS: usize = 10_000;

/// Bytes one read-back may take once each row holds its own value, whatever encoding shared it:
/// what its batches expand to, as the cost model measures a batch whose values stay as they are.
pub(super) const PUBLISHED_BYTES: usize = 16 << 20;

/// Bytes a source clause holds at once of what its reads send, unless a certifier chooses more:
/// each push's bytes as a budget charges them, each cursor's, and 256 bytes for each, given back
/// once the clause has compared a read and dropped it.
///
/// A clause holds a partition's read and one read resumed from it, or planned again, at once,
/// so its largest partition may be about half of it, and `S-PARTITION` the text of a stream's
/// rows, which may be about all of it. It reads six times this in all, across every stream, and
/// `S-RESUME` reads a source about 3.5 to six times over, so the whole source may be about one to
/// 1.7 times it. A source that sends more leaves the clause unobserved, its read stopped. A certifier that chooses another clause memory
/// ([`SourceOptions::with_clause_memory`](super::SourceOptions::with_clause_memory)) has the rows
/// a clause holds and the text it renders in proportion to it.
pub const HELD_BYTES: usize = 64 << 20;

/// Bytes each push and checkpoint a clause holds is charged beside its own, for what holds it.
pub(super) const HELD_EVENT_BYTES: usize = 256;

/// Rows a source clause holds at once of what its reads send, given back as their bytes are:
/// rows of nothing cost no bytes, and comparing them costs time all the same.
pub(super) const HELD_ROWS: usize = 1 << 20;

/// Bytes of text a clause renders of the rows it compares, at most, all it holds at once: rendering
/// stops there, and the clause is left unobserved.
///
/// `S-PARTITION` holds the text of the rows its reads have not read alike so far, and `S-RESUME`
/// compares two reads that expand to this at most.
pub const RENDERED_BYTES: usize = 64 << 20;

/// Rows rendered between two yields to the runtime, so a clause's bound can end the rendering.
pub(super) const YIELD_ROWS: usize = 4096;

/// Bytes one record of a JSON push takes at most: a record is parsed whole to compare it, and a
/// parsed record takes many times its text, so a push holding a larger one leaves the clause
/// unobserved.
pub(super) const RECORD_BYTES: usize = 1 << 20;

/// Bytes of a JSON push scanned, or made canonical, between two yields to the runtime.
pub(super) const YIELD_BYTES: usize = 1 << 20;
