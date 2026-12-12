//! The nurt connector contract: the vocabulary, the traits connectors implement, and the SDK.
//!
//! A source implements [`SourceConnector`] and one [`ReadStream`] per stream; a destination
//! implements [`DestinationConnector`], [`Session`] and [`TableWriter`]. The SDK turns them into
//! the engine-facing [`Source`] and [`Destination`] and owns the choreography that makes
//! exactly-once delivery work: cursor versioning, stop handling, barrier answers and discarding
//! stale staging at open.
//!
//! A push's and a write's batches are Arrow's: [`arrow_array`], [`arrow_buffer`] and
//! [`arrow_schema`] re-export the version the SDK speaks, so a connector need not match it by
//! hand.
//!
//! ```
//! use nurt_connector::prelude::*;
//!
//! #[derive(serde::Deserialize, schemars::JsonSchema)]
//! struct Config {
//!     rows: u64,
//! }
//!
//! struct Numbers {
//!     rows: u64,
//! }
//!
//! #[source(id = "io.example.numbers")]
//! impl SourceConnector for Numbers {
//!     type Config = Config;
//!
//!     async fn connect(config: Config, _context: &ConnectContext) -> Result<Self> {
//!         Ok(Self { rows: config.rows })
//!     }
//!
//!     async fn check(&self) -> Result<()> {
//!         Ok(())
//!     }
//!
//!     fn streams(&self) -> Streams<Self> {
//!         Streams::new().with(Counting)
//!     }
//! }
//!
//! struct Counting;
//!
//! impl ReadStream<Numbers> for Counting {
//!     type Cursor = u64;
//!
//!     fn spec(&self) -> StreamSpec {
//!         StreamSpec::new(StreamName::new("numbers").expect("valid name"))
//!     }
//!
//!     async fn read(&self, source: &Numbers, _: &Partition, mut next: u64, out: &mut Emitter<u64>) -> Result<()> {
//!         while next < source.rows {
//!             // A checkpoint seals a segment: one where the engine waits for it.
//!             if out.checkpoint_due() {
//!                 out.checkpoint(&next).await?;
//!             }
//!             let end = source.rows.min(next + 1_000);
//!             let rows: Vec<_> = (next..end).map(|n| serde_json::json!({ "n": n })).collect();
//!             out.rows(&rows).await?;
//!             next = end;
//!         }
//!         // No checkpoint after the last push: the partition is finished, and recorded done.
//!         Ok(())
//!     }
//! }
//!
//! assert_eq!(source_factory::<Numbers>().spec().id.as_str(), "io.example.numbers");
//! ```

#![forbid(unsafe_code)]

#[cfg(all(feature = "serve", panic = "abort"))]
compile_error!(
    "a served connector fails a call whose task panics by unwinding: build with panic = \"unwind\""
);

mod capabilities;
mod catalog;
mod change;
pub mod codes;
mod commit;
mod config;
pub mod cost;
mod cursor;
mod destination;
mod emitter;
mod error;
mod exclusion;
mod factory;
mod id;
pub mod instants;
pub mod json;
mod landed;
pub mod limits;
#[cfg(feature = "merge")]
pub mod merge;
mod meta;
mod schema;
mod secret;
#[cfg(feature = "serve")]
pub mod serve;
mod sink;
mod source;
mod spec;
#[cfg(feature = "sqlgen")]
pub mod sqlgen;
mod state;
#[cfg(any(test, feature = "strategy"))]
pub mod strategy;
#[cfg(feature = "testing")]
pub mod testing;
pub mod text;
mod types;
pub mod units;
#[cfg(feature = "wire")]
pub mod wire;

/// Arrow's arrays and record batches, at the version the SDK takes and gives them: a connector
/// builds and reads its batches with these, and so never matches the engine's Arrow by hand.
///
/// ```
/// use std::sync::Arc;
///
/// use nurt_connector::SegmentId;
/// use nurt_connector::arrow_array::{Int64Array, RecordBatch};
/// use nurt_connector::arrow_buffer::ScalarBuffer;
/// use nurt_connector::arrow_schema::{DataType, Field, Schema};
/// use nurt_connector::prelude::*;
///
/// /// A table writer that counts the rows it stages.
/// #[derive(Default)]
/// struct Counting(u64);
///
/// impl TableWriter for Counting {
///     async fn write(&mut self, _: SegmentId, batch: RecordBatch) -> Result<()> {
///         self.0 += u64::try_from(batch.num_rows()).expect("a count of rows");
///         Ok(())
///     }
///
///     async fn flush(&mut self) -> Result<WriteStats> {
///         Ok(WriteStats { rows: self.0, bytes: 0 })
///     }
/// }
///
/// let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
/// let column = Int64Array::new(ScalarBuffer::from(vec![1, 2, 3]), None);
/// let batch = RecordBatch::try_new(schema, vec![Arc::new(column)]).expect("a valid batch");
/// let runtime = tokio::runtime::Builder::new_current_thread().build().expect("a runtime");
/// let mut writer = Counting::default();
/// let staged = runtime.block_on(async {
///     writer.write(SegmentId(1), batch).await?;
///     writer.flush().await
/// });
/// assert_eq!(staged.expect("it stages").rows, 3);
/// ```
pub use arrow_array;
/// Arrow's buffers, which the arrays of [`arrow_array`] hold, at the version the SDK speaks.
pub use arrow_buffer;
/// Arrow's schemas, fields and data types, at the version the SDK takes and gives them.
pub use arrow_schema;
pub use capabilities::{
    Capabilities, DeleteModes, IdentifierCase, IdentifierChars, IdentifierRules, InvalidRules,
    NestedSupport, SchemaChanges, WriteModes,
};
pub use catalog::{Catalog, Checkpointing, InvalidCatalog, ReadMode, StreamSpec};
pub use change::{
    ChangeOp, OP_COLUMN, SEQ_COLUMN, UNCHANGED_COLUMN, UnchangedFlags, remap_unchanged,
    validate_change_batch,
};
pub use codes::ACKNOWLEDGED as ACKNOWLEDGED_CODE;
pub use codes::{
    COLUMN_MISSING, COMMIT_STALE, CURSOR_UNISSUED, DEADLINE_EXCEEDED, LIMIT_EXCEEDED,
    PARTITION_ID_INVALID, PERMISSION_DENIED, RETENTION_LOST, SCHEMA_CONFLICT, SCHEMA_MISSING,
    STREAM_NAME_INVALID, TABLE_MISSING, TABLE_OWNED, TEXT_UNSTORABLE, TYPE_UNSTORABLE,
    VALUE_OUT_OF_RANGE, VALUE_UNREPRESENTABLE,
};
pub use commit::{
    ChildTable, CommitKey, CommitMeta, Receipt, SegmentRange, SegmentSet, UnorderedRanges,
};
pub use config::parse as parse_config;
pub use cursor::Cursor;
pub use destination::{
    ChangeColumns, Deletion, Destination, DestinationConnector, DestinationFactory,
    DestinationSession, DestinationWriter, HistoryColumns, MergeKey, OpenContext, Opened,
    OpenedSession, RootKey, Session, TableChange, TableRef, TableWriter, WriteStats,
    destination_factory, destination_factory_from,
};
#[cfg(feature = "certify")]
pub use destination::{
    PublishedReader, PublishedRows, ReadBack, Reading, readable_destination_factory,
    readable_destination_factory_from,
};
pub use emitter::Emitter;
pub use error::{
    ConnectorError, ConnectorErrorKind, ContextExt, HostRefusal, IntoCode, IntoHint,
    LimitExceeded, Result, ResultExt, Signed, Unsigned,
};
pub use exclusion::Exclusion;
pub use factory::{RoleFactory, Serve};
pub use id::{
    ConnectorId, Epoch, GenerationId, IdError, PartitionId, PipelineId, SchemaVersion, SegmentId,
    StreamName, TablePath,
};
pub use landed::{Answer, Fence, answer};
pub use meta::{
    DELETED_AT_COLUMN, ID_COLUMN, IDX_COLUMN, IS_CURRENT_COLUMN, LOAD_EPOCH_COLUMN,
    LOADED_AT_COLUMN, PARENT_ID_COLUMN, RESERVED_PREFIX, ROOT_ID_COLUMN, ROW_HASH_COLUMN,
    VALID_FROM_COLUMN, VALID_TO_COLUMN,
};
#[cfg(feature = "macros")]
pub use nurt_connector_macros::{destination, source};
pub use nurt_wire::Limits;
pub use schema::{ColumnKey, ColumnPath, EmptyColumnPath, SchemaError, TableSchema};
pub use secret::Secret;
#[cfg(feature = "serve")]
pub use serve::serve;
pub use sink::{
    Admission, BRIDGED_EVENTS, Headroom, PartitionFeed, PartitionSink, Permit, Push, Requested,
    SourceEvent, admitted_partition_channel, partition_channel,
};
pub use source::{
    InvalidPlan, Partition, PartitionPlan, ReadRequest, ReadStream, Sent, Source,
    SourceConnector, SourceFactory, Streams, source_factory, source_factory_from,
};
#[cfg(feature = "certify")]
pub use source::{
    AcknowledgedReader, Acknowledging, acknowledging_source_factory,
    acknowledging_source_factory_from,
};
pub use spec::{BoxFuture, ConnectContext, ConnectorSpec, Role};
pub use state::{
    Fills, Identity, NameConflict, NameMap, PartitionState, PipelineState, Sequences, StateChange,
    StateEntry, StateError, StateKey, StateRecord, StreamState, TableState,
};
/// `text` in double quotes as a reader may be shown it, naming that text and no other, within
/// [`QUOTED_BYTES`](limits::QUOTED_BYTES): how a connector's message names a column, a table or
/// the key of a row it refuses.
///
/// It is [`text::quoted`], in the prelude, under a name neither a connector's own `text` module
/// nor the `quoted` it may quote SQL with hides.
///
/// ```
/// use nurt_connector::in_quotes;
///
/// let column = "note\u{202e}";
/// assert_eq!(format!("column {}", in_quotes(column)), r#"column "note\u{202e}""#);
/// ```
pub use text::quoted as in_quotes;
pub use types::{
    DecimalType, Field, Fields, LOGICAL_TYPE_KEY, LogicalType, MAX_DECIMAL_PRECISION, TimeUnit,
    TypeError, TypeKind, UnsupportedType,
};

/// Everything a connector author needs, in one import.
///
/// It is how a connector reaches the methods the SDK gives types that are not its own, which a
/// trait in scope alone gives: [`ContextExt`]'s `at` and `at_with` on a connector's own result,
/// [`ResultExt`]'s classifiers on a foreign one, and the `saturating_into` of [`Unsigned`] on a
/// count and of [`Signed`] on one a system reports signed. `Result` and the integers are std's, so
/// no inherent method can stand in for them.
/// [`ConnectorError::context`] is the error's own, and needs no import. A module that names its
/// imports, rather than glob this one, imports each trait whose methods it calls, as
/// `use nurt_connector::ContextExt as _;`.
pub mod prelude {
    pub use crate::{
        Capabilities, Catalog, Checkpointing, CommitMeta, ConnectContext, ConnectorError,
        ConnectorErrorKind, ContextExt, Cursor, DestinationConnector, Emitter, Headroom,
        LogicalType, OpenContext, Opened, Partition, PartitionId, ReadMode, ReadStream, Receipt,
        Result, ResultExt, Secret, Session, Signed, SourceConnector, StreamName, StreamSpec,
        StreamState, Streams, TableChange, TableRef, TableSchema, TableWriter, Unsigned,
        WriteStats, destination_factory, in_quotes, source_factory,
    };
    #[cfg(feature = "certify")]
    pub use crate::{PublishedRows, ReadBack, readable_destination_factory};
    #[cfg(feature = "macros")]
    pub use crate::{destination, source};
}
