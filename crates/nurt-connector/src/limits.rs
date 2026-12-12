//! The limits a connector meets: the protocol's, and those the connector SDK keeps beside them.
//!
//! The protocol's own, defined by `nurt_wire::limits`, are named here as constants a connector
//! compares against and bounds its configuration's schema by, as
//! `#[schemars(range(max = BATCH_ROWS))]`: what a push, a schema, a cursor, a catalog, state and a
//! configuration may hold where a host lowers none, and the least a host may lower each to. The
//! limits one connection agreed, which a host may have lowered, are its
//! [`Limits`](crate::Limits).
//!
//! The SDK's own bound what an identifier, a catalog, a plan, a destination's reserved names, a
//! served source's acknowledgeable positions, a connector's errors and its configuration's schema
//! may hold, how short a destination's identifiers may be, how many connections a listening
//! connector holds, and what a message gives a value it quotes.

mod listen;
#[cfg(test)]
mod tests;

pub use listen::{ListenLimits, TooFewDescriptors, UnfairSessions};
pub use nurt_wire::Limit;
pub use nurt_wire::limits::{
    BATCH_ROWS, BATCH_VALUES, CATALOG_BYTES, CONFIG_BYTES, CONTROL_MESSAGE_BYTES,
    CONTROL_STRING_BYTES, CURSOR_BYTES, DICTIONARY_FRAMES, FRAME_BYTES, JSON_PUSH_BYTES,
    MIN_BATCH_ROWS, MIN_BATCH_VALUES, MIN_CURSOR_BYTES, MIN_DICTIONARY_BYTES, MIN_FRAME_BYTES,
    NESTING_DEPTH, SCHEMA_BYTES, SCHEMA_COLUMNS, STAGED_FRAMES, STATE_BYTES,
};

/// Streams: bounds one catalog.
pub const MAX_CATALOG_STREAMS: usize = 65_536;

/// Partitions: bounds the partitions one plan of a stream names.
///
/// The engine tracks each partition a plan names until its read ends, and starts a task to read
/// it: a partition waiting for its turn costs about a kilobyte, outside the memory budget.
pub const MAX_PLAN_PARTITIONS: usize = 16_384;

/// Words: bounds the words a destination reserves.
pub const MAX_RESERVED_WORDS: usize = 4096;

/// Prefixes: bounds the table prefixes a destination reserves.
pub const MAX_RESERVED_PREFIXES: usize = 64;

/// Bytes: bounds one word or table prefix a destination reserves.
pub const MAX_RESERVED_BYTES: usize = 256;

/// Bytes: the size of one key of a table path's segment that [`MAX_TABLE_PATH_SEGMENT_BYTES`]
/// makes room for, though a segment is checked against that limit alone.
pub const MAX_TABLE_PATH_KEY_BYTES: usize = 256;

/// Bytes: bounds one segment of a table path.
///
/// It makes room for [`NESTING_DEPTH`] keys of up to
/// [`MAX_TABLE_PATH_KEY_BYTES`] bytes each, every `.` and `\` within a key escaped by `\`, the
/// keys joined by `.`.
#[expect(
    clippy::cast_possible_truncation,
    reason = "the nesting limit is a few dozen levels"
)]
pub const MAX_TABLE_PATH_SEGMENT_BYTES: usize = {
    let keys = NESTING_DEPTH as usize;
    keys * 2 * MAX_TABLE_PATH_KEY_BYTES + keys - 1
};

/// Bytes: bounds a [`PartitionId`](crate::PartitionId).
///
/// A source that builds its partitions' ids from what it reads, as a range's bounds, keeps each
/// within it; one past it is refused, and
/// [`partition_id_invalid`](crate::ConnectorError::partition_id_invalid) refusing it carries this
/// limit, in process and to a served source's host, under the protocol's name for it,
/// [`Limit::PartitionIdBytes`].
pub const MAX_PARTITION_ID_BYTES: usize = 256;

/// Bytes: bounds a [`StreamName`](crate::StreamName)'s name, and its namespace apart.
pub const MAX_STREAM_NAME_BYTES: usize = 256;

/// Bytes: bounds a [`PipelineId`](crate::PipelineId).
pub const MAX_PIPELINE_ID_BYTES: usize = 128;

/// Bytes: bounds a [`ConnectorId`](crate::ConnectorId).
pub const MAX_CONNECTOR_ID_BYTES: usize = 128;

/// Bytes: the least identifier length a destination may declare, which holds an identifier's
/// hash, the `_` before it, and a character of its name.
pub const MIN_IDENTIFIER_LEN: u16 = 16;

/// Positions: how many checkpoints its reads sent one host a served source remembers, to hear
/// that host report one of them committed, and for how many partitions their newest checkpoint
/// and where their latest read started.
///
/// Beyond them the oldest checkpoint is forgotten, and a report of it answered unsent while the
/// rest of the report applies; the partitions are counted apart, so no number of checkpoints
/// forgets a partition's newest or where its read started. A checkpoint costs about thirty bytes
/// and a partition about fifty, so a host costs the connector some twenty megabytes at most.
pub const MAX_ACKNOWLEDGEABLE: usize = 1 << 18;

/// Bytes: bounds the message, the hint and each cause of a connector's error as a host keeps it.
pub const MAX_ERROR_TEXT_BYTES: usize = 4096;

/// Bytes: bounds the machine code of a connector's error as a host keeps it.
pub const MAX_ERROR_CODE_BYTES: usize = 128;

/// Causes: bounds the chain of causes of a connector's error a host keeps.
pub const MAX_ERROR_CAUSES: usize = 8;

/// Bytes: what a message gives one value it quotes with [`in_quotes`](crate::in_quotes),
/// as each field of the key of a row it refuses; a message quoting a few such stays far within
/// [`MAX_ERROR_TEXT_BYTES`].
pub const QUOTED_BYTES: usize = 128;

/// Bytes: bounds each cause of an error a served connector sends its host, so the
/// [`MAX_ERROR_CAUSES`] it sends take no more than the control string limit beside its message,
/// and a failed call's trailers fit the host's header limit.
pub const SENT_CAUSE_BYTES: u64 = 8 * 1024;

/// Bytes: bounds the hint of an error a served connector sends its host, which a failed call's
/// trailers carry beside its message and causes within the host's header limit.
pub const SENT_HINT_BYTES: u64 = 8 * 1024;

/// Bytes: bounds the subject of an error a served connector sends its host, which a failed
/// call's trailers carry beside its message, causes and hint within the host's header limit; a
/// longer one is sent in the message alone.
pub const SENT_SUBJECT_BYTES: u64 = 8 * 1024;

/// Bytes: bounds the JSON schema of a connector's configuration, as its handshake answers it.
pub const MAX_CONFIG_SCHEMA_BYTES: usize = 1024 * 1024;
