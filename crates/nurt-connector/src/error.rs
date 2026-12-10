//! The error type every connector returns.

#[cfg_attr(
    not(feature = "wire"),
    expect(
        unreachable_pub,
        reason = "the codes are public through `wire`, which this build leaves out"
    )
)]
pub(crate) mod codes;
mod hint;
#[cfg(test)]
mod tests;

use std::error::Error as StdError;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use crate::id::IdError;
use codes::{
    CONFIGURE_REPEATED, HOST_CODES, INVALID_CODE, INVALID_MESSAGE, MALFORMED_FRAME,
    PROTOCOL_VERSION, TRANSPORT, UNENCODABLE_BATCH, UNSENDABLE_TYPE,
};
pub use hint::IntoHint;

/// A connector result.
pub type Result<T, E = ConnectorError> = std::result::Result<T, E>;

/// The code of the error a source reports where it no longer holds what a read would resume
/// from: its retention dropped it.
pub const RETENTION_LOST: &str = "retention_lost";

/// The code of the error a read fails with where it is asked to start from a cursor its source
/// cannot have issued, as one beyond everything the source holds.
pub const CURSOR_UNISSUED: &str = "cursor_unissued";

/// The code of the error a call into a connector fails with once it takes longer than its
/// deadline.
pub const DEADLINE_EXCEEDED: &str = "deadline_exceeded";

/// The code of the error a destination refuses a schema change with where its table already
/// holds what the change would make otherwise, such as a column of another type, changing
/// nothing: the engine resolves the change again around it.
pub const SCHEMA_CONFLICT: &str = "schema_conflict";

/// The code of the error a destination answers a pipeline with where it refers to a table another
/// pipeline created.
pub const TABLE_OWNED: &str = "table_owned";

/// The code of the `Config` error naming a schema, a database's namespace of tables, that the
/// connector was told to read or write in and its system does not hold.
pub const SCHEMA_MISSING: &str = "schema_missing";

/// The code of the `Config` error naming a table the connector was told to read or write that
/// its system does not hold.
pub const TABLE_MISSING: &str = "table_missing";

/// The code of the error naming a column a table lacks: a `Config` error where the connector
/// was told of it, as the column a source reads in order of, and a `Data` error where rows were
/// written with it and the table a commit publishes them into lacks it.
pub const COLUMN_MISSING: &str = "column_missing";

/// The code of the `Auth` error for what the connector's credentials may not do that it was
/// asked to, as reading a table, writing into a schema or making a table in it.
pub const PERMISSION_DENIED: &str = "permission_denied";

/// The code of the `Config` error refusing what a source would read as a stream, as a table,
/// whose name no [`StreamName`](crate::StreamName) takes: an empty or a too long one, or one
/// holding a character that acts on a terminal or reorders or hides the text around it.
///
/// A source refuses it, rather than leave it out or name its stream otherwise: left out, what
/// it was told or found to read would go unread unseen, and a name made up could be another
/// stream's. [`ConnectorError::stream_name_invalid`] makes the refusal, and its hint says how
/// to rename it or leave it out. What would never be a stream, as a hidden file is to a files
/// source, is no stream whatever its name, and is not refused.
pub const STREAM_NAME_INVALID: &str = "stream_name_invalid";

/// The code of the `Config` error refusing what a source would read as a partition, as a file
/// of a stream's directory, whose name no [`PartitionId`](crate::PartitionId) takes, as
/// [`STREAM_NAME_INVALID`] refuses a stream's: [`ConnectorError::partition_id_invalid`] makes
/// the refusal.
pub const PARTITION_ID_INVALID: &str = "partition_id_invalid";

/// The code of the `Fenced` error a commit fails with where it expects another commit landed
/// than the last that did, as a copy a later commit overtook does: it publishes nothing.
pub const COMMIT_STALE: &str = "commit_stale";

/// The code of the error for a size or a count beyond a numeric limit, which always carries the
/// limit: made by [`ConnectorError::exceeds`] for a value or a row, and
/// [`ConnectorError::config_exceeds`] for a configured value.
///
/// Where another code of a refused value fits too, this one wins ([`ConnectorError`]).
pub const LIMIT_EXCEEDED: &str = nurt_wire::limits::LIMIT_EXCEEDED;

/// The code of the `Data` error refusing a value beyond the range its column holds: larger or
/// smaller than any it holds, of more integer digits, or a date or an instant outside its
/// calendar; one within that range is [`VALUE_UNREPRESENTABLE`] where it is refused.
pub const VALUE_OUT_OF_RANGE: &str = "value_out_of_range";

/// The code of the `Data` error refusing a value within its column's range that the column
/// would hold only as another value, or not at all: one finer than it keeps, a float it would
/// change, or a special value its type has no place for, as an infinite date or a decimal's
/// `NaN`.
pub const VALUE_UNREPRESENTABLE: &str = "value_unrepresentable";

/// The code of the `Data` error refusing text that holds a character the destination's text
/// does not store, as a NUL, ahead of [`VALUE_UNREPRESENTABLE`].
pub const TEXT_UNSTORABLE: &str = "text_unstorable";

/// The code of the `Data` error refusing a batch's column whose Arrow type its table's column
/// does not hold when the batch is written, before any of its values is looked at.
pub const TYPE_UNSTORABLE: &str = "type_unstorable";

/// The code of the error a destination that cannot read back what it published refuses to.
pub(crate) const PUBLISHED_CODE: &str = "published";

/// Every code the protocol publishes besides [`HOST_CODES`]: each says nothing of what a
/// connector was sent, and a host keeps it as it is.
const PUBLISHED_CODES: &[&str] = &[
    RETENTION_LOST,
    CURSOR_UNISSUED,
    DEADLINE_EXCEEDED,
    SCHEMA_CONFLICT,
    TABLE_OWNED,
    SCHEMA_MISSING,
    TABLE_MISSING,
    COLUMN_MISSING,
    PERMISSION_DENIED,
    STREAM_NAME_INVALID,
    PARTITION_ID_INVALID,
    COMMIT_STALE,
    VALUE_OUT_OF_RANGE,
    VALUE_UNREPRESENTABLE,
    TEXT_UNSTORABLE,
    TYPE_UNSTORABLE,
    INVALID_CODE,
    INVALID_MESSAGE,
    PROTOCOL_VERSION,
    CONFIGURE_REPEATED,
    TRANSPORT,
    MALFORMED_FRAME,
    UNSENDABLE_TYPE,
    UNENCODABLE_BATCH,
    PUBLISHED_CODE,
    crate::source::ACKNOWLEDGED_CODE,
    LIMIT_EXCEEDED,
    nurt_wire::limits::LIMIT_BELOW_MINIMUM,
];

/// Whether the protocol publishes `code`, which a host then keeps as it is.
pub(crate) fn published(code: &str) -> bool {
    HOST_CODES.contains(&code) || PUBLISHED_CODES.contains(&code)
}

/// What kind of failure a [`ConnectorError`] reports; the engine decides retries from it.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConnectorErrorKind {
    /// The configuration is invalid or refers to something that does not exist.
    Config,
    /// Credentials are missing, wrong or lack a permission.
    Auth,
    /// A failure that may succeed on retry.
    Transient,
    /// The remote system asked the caller to slow down.
    RateLimited,
    /// A value or batch is malformed or exceeds a limit.
    Data,
    /// The request needs a capability the connector does not have.
    Unsupported,
    /// A newer session holds the destination; this session may not commit.
    Fenced,
    /// The engine asked the connector to stop.
    Stopped,
    /// A bug in the connector.
    Internal,
}

/// A numeric limit that a value exceeded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LimitExceeded {
    /// The limit's name: a [`Limit`](crate::limits::Limit)'s, or one the connector names its own
    /// limit by.
    pub name: &'static str,
    /// The largest allowed value.
    pub limit: u64,
    /// The value seen.
    pub actual: u64,
}

impl LimitExceeded {
    /// The limit `name`, of `limit`, that a size or a count of `actual` exceeded, each in
    /// whichever [`Unsigned`] its caller holds it: one no `u64` holds is `u64::MAX`, so it reads
    /// as beyond any limit.
    ///
    /// ```
    /// use nurt_connector::{ConnectorError, LimitExceeded};
    ///
    /// let (limit, held): (usize, usize) = (64, 100);
    /// let error = ConnectorError::exceeds(LimitExceeded::new("row bytes", limit, held));
    /// assert_eq!(error.to_string(), "row bytes is 100, over the limit of 64");
    /// ```
    ///
    /// No size or count is negative, nor a flag, so neither compiles:
    ///
    /// ```compile_fail
    /// let _ = nurt_connector::LimitExceeded::new("row bytes", 64_u64, -1_i64);
    /// ```
    ///
    /// ```compile_fail
    /// let _ = nurt_connector::LimitExceeded::new("row bytes", 64_u64, true);
    /// ```
    pub fn new(name: &'static str, limit: impl Unsigned, actual: impl Unsigned) -> Self {
        Self {
            name,
            limit: limit.saturating_into(),
            actual: actual.saturating_into(),
        }
    }
}

/// An unsigned integer a size or a count is held in, as [`LimitExceeded::new`] takes one: `u8`
/// to `u128` and `usize`, and no other, since no size or count is negative or a flag.
///
/// It is sealed: these integers have it, and nothing else may.
pub trait Unsigned: sealed::Saturating {
    /// The count as `U`, or `U`'s largest where `U` holds less: one converted so reads as beyond
    /// whatever limit `U` holds, never as a smaller count.
    ///
    /// It is in the prelude, so a connector's arithmetic on counts of other widths converts in
    /// one call:
    ///
    /// ```
    /// use nurt_connector::prelude::*;
    ///
    /// let columns: usize = 12;
    /// let counted: u64 = columns.saturating_into();
    /// assert_eq!(counted, 12);
    /// assert_eq!(u128::MAX.saturating_into::<u64>(), u64::MAX);
    /// assert_eq!(u64::MAX.saturating_into::<usize>(), usize::MAX);
    /// ```
    #[must_use]
    fn saturating_into<U: Unsigned>(self) -> U {
        U::from_widest(self.widest())
    }
}

mod sealed {
    /// What [`Unsigned`](super::Unsigned) is sealed by: an integer the crate saturates.
    pub trait Saturating: Copy {
        /// The value as a `u128`, which holds every one.
        fn widest(self) -> u128;

        /// `value` as this integer, its largest where it holds less.
        fn from_widest(value: u128) -> Self;
    }

    /// What [`ContextExt`](super::ContextExt) is sealed by: a connector's own result.
    pub trait OwnResult {}

    impl<T> OwnResult for super::Result<T> {}
}

/// Makes each integer given `Unsigned`, saturating where it holds less than a `u128`.
macro_rules! unsigned {
    ($($integer:ty),*) => {$(
        impl sealed::Saturating for $integer {
            fn widest(self) -> u128 {
                // A `usize` of more than 128 bits is no platform's.
                u128::try_from(self).unwrap_or(u128::MAX)
            }

            fn from_widest(value: u128) -> Self {
                Self::try_from(value).unwrap_or(Self::MAX)
            }
        }

        impl Unsigned for $integer {}
    )*};
}

unsigned!(u8, u16, u32, u64, u128, usize);

impl From<nurt_wire::Refusal> for LimitExceeded {
    fn from(refusal: nurt_wire::Refusal) -> Self {
        Self {
            name: refusal.field.name(),
            limit: refusal.limit,
            actual: refusal.actual,
        }
    }
}

impl From<nurt_wire::Refusal> for ConnectorError {
    fn from(refusal: nurt_wire::Refusal) -> Self {
        Self::exceeds(refusal.into())
    }
}

/// A connector failure: a kind, a one-line message, an optional machine code, an optional hint
/// at how to mend it, and the cause.
///
/// # Refusing a value
///
/// A value, a row or a column the connector cannot take is a
/// [`Data`](ConnectorErrorKind::Data) error coded with the SDK's names for refused values,
/// which every connector shares and a host keeps as they are; where more than one fits, the
/// first here wins:
///
/// 1. [`LIMIT_EXCEEDED`]: a size or a count beyond a numeric limit, as a row's bytes beyond what
///    a batch or the destination holds; [`exceeds`](Self::exceeds) makes it, with the limit.
/// 2. [`TYPE_UNSTORABLE`]: a batch's column of an Arrow type its table's column does not hold
///    when the batch is written.
/// 3. [`TEXT_UNSTORABLE`]: text holding a character the destination's text does not store.
/// 4. [`VALUE_OUT_OF_RANGE`]: a value beyond the range its column holds.
/// 5. [`VALUE_UNREPRESENTABLE`]: a value within that range its column would hold only as
///    another, or not at all.
///
/// Its message names the column, and a row by its key, each quoted with
/// [`in_quotes`](crate::in_quotes). A type a destination never stores it leaves out of
/// its [`Capabilities::types`](crate::Capabilities::types): the engine lowers a column of one
/// before a table or a batch holds it, and a schema change asking for one anyway is refused
/// as [`Unsupported`](ConnectorErrorKind::Unsupported), not with these codes.
///
/// # Refusing what it was told to read or write
///
/// A connector that cannot find, reach or name what its configuration names, or what a stream
/// needs of its system, codes the error with the SDK's names for it, which a host keeps as they
/// are:
///
/// - [`SCHEMA_MISSING`], [`TABLE_MISSING`] and [`COLUMN_MISSING`]: a schema, a table or a
///   column its system does not hold, a [`Config`](ConnectorErrorKind::Config) error;
/// - [`PERMISSION_DENIED`]: what its credentials may not do, an
///   [`Auth`](ConnectorErrorKind::Auth) error;
/// - [`STREAM_NAME_INVALID`]: what a source would read as a stream whose name no
///   [`StreamName`](crate::StreamName) takes, which
///   [`stream_name_invalid`](Self::stream_name_invalid) refuses, and [`PARTITION_ID_INVALID`]
///   what it would read as a partition whose name no [`PartitionId`](crate::PartitionId) takes,
///   which [`partition_id_invalid`](Self::partition_id_invalid) refuses;
/// - [`LIMIT_EXCEEDED`]: a configured value beyond a limit, which
///   [`config_exceeds`](Self::config_exceeds) makes.
#[derive(Debug, thiserror::Error)]
#[error("{message}")]
pub struct ConnectorError {
    kind: ConnectorErrorKind,
    // The texts are boxed, so a `Result` of one stays within clippy's `result_large_err`.
    message: Box<str>,
    code: Option<Arc<str>>,
    retry_after: Option<Duration>,
    limit: Option<LimitExceeded>,
    hint: Option<Box<str>>,
    #[source]
    source: Option<Box<dyn StdError + Send + Sync>>,
}

impl ConnectorError {
    /// An error of `kind` with a one-line message naming its subject.
    pub fn new(kind: ConnectorErrorKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into().into_boxed_str(),
            code: None,
            retry_after: None,
            limit: None,
            hint: None,
            source: None,
        }
    }

    /// A [`ConnectorErrorKind::Config`] error.
    pub fn config(message: impl Into<String>) -> Self {
        Self::new(ConnectorErrorKind::Config, message)
    }

    /// A [`ConnectorErrorKind::Auth`] error.
    pub fn auth(message: impl Into<String>) -> Self {
        Self::new(ConnectorErrorKind::Auth, message)
    }

    /// A [`ConnectorErrorKind::Transient`] error.
    pub fn transient(message: impl Into<String>) -> Self {
        Self::new(ConnectorErrorKind::Transient, message)
    }

    /// A [`ConnectorErrorKind::Data`] error.
    pub fn data(message: impl Into<String>) -> Self {
        Self::new(ConnectorErrorKind::Data, message)
    }

    /// A [`ConnectorErrorKind::Unsupported`] error.
    pub fn unsupported(message: impl Into<String>) -> Self {
        Self::new(ConnectorErrorKind::Unsupported, message)
    }

    /// A [`ConnectorErrorKind::Internal`] error.
    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(ConnectorErrorKind::Internal, message)
    }

    /// A [`ConnectorErrorKind::RateLimited`] error, with the wait the remote asked for.
    pub fn rate_limited(message: impl Into<String>, retry_after: Option<Duration>) -> Self {
        Self {
            retry_after,
            ..Self::new(ConnectorErrorKind::RateLimited, message)
        }
    }

    /// The error a connector returns when a newer session has fenced this one.
    pub fn fenced(message: impl Into<String>) -> Self {
        Self::new(ConnectorErrorKind::Fenced, message)
    }

    /// A data error coded [`RETENTION_LOST`]: the source no longer holds what a read would resume
    /// from, as a log whose retention dropped it.
    pub fn retention_lost(message: impl Into<String>) -> Self {
        Self::data(message).with_code(RETENTION_LOST)
    }

    /// A data error coded [`CURSOR_UNISSUED`]: the read was asked to start from a cursor the
    /// source cannot have issued, which it must refuse before it sends anything.
    pub fn cursor_unissued(message: impl Into<String>) -> Self {
        Self::data(message).with_code(CURSOR_UNISSUED)
    }

    /// The error emitting returns once the engine has asked the connector to stop.
    pub fn stopped() -> Self {
        Self::new(
            ConnectorErrorKind::Stopped,
            "the engine asked the connector to stop",
        )
    }

    /// A [`ConnectorErrorKind::Data`] error for a value over a limit, coded [`LIMIT_EXCEEDED`],
    /// which carries the limit; [`context`](Self::context) names what passed it.
    pub fn exceeds(limit: LimitExceeded) -> Self {
        let message = format!(
            "{} is {}, over the limit of {}",
            limit.name, limit.actual, limit.limit
        );
        Self {
            limit: Some(limit),
            ..Self::data(message).with_code(LIMIT_EXCEEDED)
        }
    }

    /// A [`ConnectorErrorKind::Config`] error for a configured value over a limit, coded
    /// [`LIMIT_EXCEEDED`], which carries the limit as [`exceeds`](Self::exceeds) does.
    pub fn config_exceeds(limit: LimitExceeded) -> Self {
        Self {
            kind: ConnectorErrorKind::Config,
            ..Self::exceeds(limit)
        }
    }

    /// The [`ConnectorErrorKind::Config`] error coded [`STREAM_NAME_INVALID`] refusing what
    /// `subject` names, whose name no [`StreamName`](crate::StreamName) takes, its message saying
    /// why as `refused` does, which stays its cause: the SDK's one refusal of such a name, so
    /// every source refuses one alike, naming what bore it.
    ///
    /// The SDK's own words quote no more of the name than the character that made it no
    /// stream's, as [`in_quotes`](crate::in_quotes) quotes it: `subject` names it, quoted with
    /// `in_quotes`, which escapes that character. A source may say with
    /// [`with_hint`](Self::with_hint) how to rename it or leave it out. A name or a namespace
    /// past [`MAX_STREAM_NAME_BYTES`](crate::limits::MAX_STREAM_NAME_BYTES) carries that
    /// [`limit`](Self::limit).
    ///
    /// ```
    /// use nurt_connector::STREAM_NAME_INVALID;
    /// use nurt_connector::prelude::*;
    ///
    /// let (schema, table) = ("public", "left\u{202e}right");
    /// let hint = "rename it, or revoke the role's SELECT on it";
    /// let error = StreamName::with_namespace(schema, table)
    ///     .map_err(|refused| {
    ///         let subject = format!("table {}.{}", in_quotes(schema), in_quotes(table));
    ///         ConnectorError::stream_name_invalid(subject, refused).with_hint(hint)
    ///     })
    ///     .unwrap_err();
    /// assert_eq!((error.code(), error.hint()), (Some(STREAM_NAME_INVALID), Some(hint)));
    /// let said = concat!(
    ///     r#"table "public"."left\u{202e}right": no stream takes its name: "#,
    ///     r#"stream name contains "\u{202e}", which is not allowed"#,
    /// );
    /// assert_eq!(error.to_string(), said);
    /// ```
    pub fn stream_name_invalid(subject: impl fmt::Display, refused: IdError) -> Self {
        Self::name_refused("no stream takes its name", STREAM_NAME_INVALID, refused)
            .context(subject)
    }

    /// The [`ConnectorErrorKind::Config`] error coded [`PARTITION_ID_INVALID`] refusing what
    /// `subject` names, whose name no [`PartitionId`](crate::PartitionId) takes, its message
    /// saying why as `refused` does, which stays its cause, as
    /// [`stream_name_invalid`](Self::stream_name_invalid) refuses a stream's: a name past [`MAX_PARTITION_ID_BYTES`](crate::limits::MAX_PARTITION_ID_BYTES)
    /// carries that [`limit`](Self::limit).
    ///
    /// ```
    /// use nurt_connector::prelude::*;
    /// use nurt_connector::{PARTITION_ID_INVALID, PartitionId};
    ///
    /// let file = "orders\u{202e}.jsonl";
    /// let error = PartitionId::parse(file)
    ///     .map_err(|refused| {
    ///         ConnectorError::partition_id_invalid(format!("file {}", in_quotes(file)), refused)
    ///     })
    ///     .unwrap_err();
    /// assert_eq!(error.code(), Some(PARTITION_ID_INVALID));
    /// ```
    pub fn partition_id_invalid(subject: impl fmt::Display, refused: IdError) -> Self {
        Self::name_refused("no partition takes its name", PARTITION_ID_INVALID, refused)
            .context(subject)
    }

    /// The `Config` error coded `code` refusing a name no identifier takes, saying `message` and
    /// then why, as `refused` does, which stays its cause; where it is too long, its limit.
    ///
    /// The message ends in the cause's own words, which a report shows once.
    fn name_refused(message: &str, code: &'static str, refused: IdError) -> Self {
        Self {
            limit: refused.limit(),
            ..Self::config(format!("{message}: {refused}"))
                .with_code(code)
                .with_source(refused)
        }
    }

    /// The [`ConnectorErrorKind::Config`] error coded [`TABLE_OWNED`] a destination answers when a
    /// pipeline refers to `table`, which the pipeline `owner` created.
    pub fn table_owned(table: &str, owner: &str) -> Self {
        Self::config(format!("table {table} belongs to pipeline {owner}")).with_code(TABLE_OWNED)
    }

    /// Attaches a stable machine code: the SDK's where one means the failure, as
    /// [`PERMISSION_DENIED`], else the connector's own, such as `pg.lock_timeout`.
    #[must_use]
    pub fn with_code(mut self, code: impl Into<Arc<str>>) -> Self {
        self.code = Some(code.into());
        self
    }

    /// The error as one of `kind`, keeping its message, code, limit, wait, hint and causes: how a
    /// connector says what a failure it classified is where it meets it, as a refusal its
    /// server answers to a statement that retrying mends.
    ///
    /// An error formatted into another's message would keep its words and drop the rest; this
    /// keeps them all. [`context`](Self::context) names where it arose, and
    /// [`with_code`](Self::with_code) gives it its new kind's code.
    ///
    /// ```
    /// use nurt_connector::{ConnectorError, ConnectorErrorKind};
    ///
    /// let refused = ConnectorError::internal("0A000: cached plan must not change result type")
    ///     .with_hint("connect again");
    /// let stale = refused
    ///     .context("a statement kept prepared on its connection")
    ///     .with_kind(ConnectorErrorKind::Transient)
    ///     .with_code("pg.statement_stale");
    /// assert!(stale.is_retryable());
    /// assert_eq!(stale.hint(), Some("connect again"));
    /// ```
    #[must_use]
    pub fn with_kind(mut self, kind: ConnectorErrorKind) -> Self {
        self.kind = kind;
        self
    }

    /// Says how its user may mend the failure, as `list fewer schemas`, apart from the message
    /// and the subject [`context`](Self::context) names.
    ///
    /// A host keeps it as it keeps the message, scrubbed, shown and bounded, and an error report
    /// gives it beside the message as the connector's own words, never as its host's advice.
    ///
    /// ```
    /// use nurt_connector::{ConnectorError, LimitExceeded};
    ///
    /// let limit = LimitExceeded::new("schemas", 64_u64, 65_u64);
    /// let error = ConnectorError::config_exceeds(limit).with_hint("list fewer schemas");
    /// assert_eq!(error.hint(), Some("list fewer schemas"));
    /// assert_eq!(error.to_string(), "schemas is 65, over the limit of 64");
    /// ```
    ///
    /// It takes an [`Option`] of a hint as readily, so a hint only some failures have is given
    /// in one call. A hint of `None`, or of nothing but whitespace, is no hint, and the error
    /// keeps the hint it has, if any, as one a [`context`](Self::context) kept:
    ///
    /// ```
    /// use nurt_connector::ConnectorError;
    ///
    /// let held: Option<&str> = None;
    /// let error = ConnectorError::transient("a lock was held").with_hint(held);
    /// assert_eq!(error.hint(), None);
    /// let error = error.with_hint("connect again").with_hint(held);
    /// assert_eq!(error.hint(), Some("connect again"));
    /// ```
    #[must_use]
    pub fn with_hint(mut self, hint: impl IntoHint) -> Self {
        if let Some(hint) = hint::text(hint) {
            self.hint = Some(hint);
        }
        self
    }

    /// Names `subject` before the error's message, `table orders: …`, keeping its kind, code,
    /// limit, wait, hint and causes: a connector names where an error arose without making
    /// another.
    ///
    /// ```
    /// use nurt_connector::{ConnectorError, LIMIT_EXCEEDED, LimitExceeded, in_quotes};
    ///
    /// let limit = LimitExceeded::new("row bytes", 64_u64, 100_u64);
    /// let column = in_quotes("note");
    /// let error = ConnectorError::exceeds(limit).context(format_args!("column {column}"));
    /// assert_eq!(error.to_string(), r#"column "note": row bytes is 100, over the limit of 64"#);
    /// assert_eq!((error.code(), error.limit()), (Some(LIMIT_EXCEEDED), Some(limit)));
    /// ```
    #[must_use]
    pub fn context(mut self, subject: impl fmt::Display) -> Self {
        self.message = format!("{subject}: {}", self.message).into_boxed_str();
        self
    }

    /// Sets how long to wait before retrying, as a connector at the other end of the wire said.
    #[cfg(feature = "wire")]
    #[must_use]
    pub(crate) fn with_retry_after(mut self, retry_after: Option<Duration>) -> Self {
        self.retry_after = retry_after;
        self
    }

    /// Sets the limit exceeded, as a connector at the other end of the wire said.
    #[cfg(feature = "wire")]
    #[must_use]
    pub(crate) fn with_limit(mut self, limit: Option<LimitExceeded>) -> Self {
        self.limit = limit;
        self
    }

    /// Attaches the underlying cause.
    #[must_use]
    pub fn with_source(mut self, source: impl StdError + Send + Sync + 'static) -> Self {
        self.source = Some(Box::new(source));
        self
    }

    /// This error as a host keeps one a connector raised, in process or over the wire: its
    /// kind, wait and limit, its message, its hint and each of its causes passed through
    /// `scrubbed` and then [shown](crate::text::shown) within their limits, and its code whole
    /// or not at all:
    /// one the protocol publishes as it is, and another `scrubbed` would change as
    /// [`INVALID_CODE`].
    ///
    /// At most [`MAX_ERROR_CAUSES`](crate::limits::MAX_ERROR_CAUSES) causes are kept, as text:
    /// the errors they were are not.
    #[must_use]
    pub fn received(&self, scrubbed: &dyn Fn(String) -> String) -> Self {
        use crate::limits::{MAX_ERROR_CODE_BYTES, MAX_ERROR_TEXT_BYTES};
        let text = |raw: String| crate::text::shown(scrubbed(raw), MAX_ERROR_TEXT_BYTES);
        let causes = self.causes().map(text).collect();
        // A code is a name the engine branches on: rewritten, it would name another.
        let code = self.code.as_deref().map(|code| {
            let kept = published(code) || scrubbed(code.to_owned()) == code;
            let code = if kept { code } else { INVALID_CODE };
            Arc::from(crate::text::shown(code, MAX_ERROR_CODE_BYTES))
        });
        Self {
            kind: self.kind,
            message: text(self.message.to_string()).into_boxed_str(),
            code,
            retry_after: self.retry_after,
            limit: self.limit,
            hint: self
                .hint
                .as_deref()
                .map(|hint| text(hint.to_owned()).into_boxed_str()),
            source: None,
        }
        .with_causes(causes)
    }

    /// The texts of the error's first [`MAX_ERROR_CAUSES`](crate::limits::MAX_ERROR_CAUSES)
    /// causes, the outermost first.
    pub(crate) fn causes(&self) -> impl Iterator<Item = String> {
        let mut cause = StdError::source(self);
        std::iter::from_fn(move || {
            let error = cause?;
            cause = error.source();
            Some(error.to_string())
        })
        .take(crate::limits::MAX_ERROR_CAUSES)
    }

    /// The error with `causes`, texts the outermost first, as its causes in place of its own,
    /// [`MAX_ERROR_CAUSES`](crate::limits::MAX_ERROR_CAUSES) of them at most.
    #[must_use]
    pub(crate) fn with_causes(mut self, causes: Vec<String>) -> Self {
        let source = causes
            .into_iter()
            .take(crate::limits::MAX_ERROR_CAUSES)
            .rev()
            .fold(None, |source, text| Some(Box::new(Cause { text, source })));
        self.source = source.map(|cause| cause as Box<dyn StdError + Send + Sync>);
        self
    }

    /// The failure's kind.
    pub fn kind(&self) -> ConnectorErrorKind {
        self.kind
    }

    /// The machine code, if one was attached.
    pub fn code(&self) -> Option<&str> {
        self.code.as_deref()
    }

    /// How long the remote asked the caller to wait.
    pub fn retry_after(&self) -> Option<Duration> {
        self.retry_after
    }

    /// The limit a size or a count passed: an [`exceeds`](Self::exceeds) or a
    /// [`config_exceeds`](Self::config_exceeds) error's, and a name's that
    /// [`stream_name_invalid`](Self::stream_name_invalid) or
    /// [`partition_id_invalid`](Self::partition_id_invalid) refuses for its length.
    ///
    /// A host keeps it only under a name the protocol gives a limit
    /// ([`Limit`](crate::limits::Limit)): a served connector's error of a limit its SDK or the
    /// connector names, as `partition id bytes`, reaches its host without one.
    pub fn limit(&self) -> Option<LimitExceeded> {
        self.limit
    }

    /// How its user may mend the failure, where the connector said.
    pub fn hint(&self) -> Option<&str> {
        self.hint.as_deref()
    }

    /// Whether retrying the operation may succeed.
    pub fn is_retryable(&self) -> bool {
        matches!(
            self.kind,
            ConnectorErrorKind::Transient | ConnectorErrorKind::RateLimited
        )
    }
}

/// What a connector's host refused of its answer, which the host gives as the cause of the error
/// it answers with in the connector's place: its code is the host's, never the connector's.
///
/// No connector a host placed can give one: a host keeps a connector's causes only as text
/// ([`ConnectorError::received`]), and a cause crosses no wire as the error it was.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("refused by the connector's host as {code}")]
pub struct HostRefusal {
    code: &'static str,
}

impl HostRefusal {
    /// A refusal coded `code`, one of the host's.
    pub const fn new(code: &'static str) -> Self {
        Self { code }
    }

    /// The host's code.
    pub const fn code(&self) -> &'static str {
        self.code
    }

    /// The refusal `error` is the host's answer with, where it is one.
    pub fn of(error: &ConnectorError) -> Option<Self> {
        StdError::source(error)?.downcast_ref::<Self>().copied()
    }
}

/// A cause of a connector's error, as the text a host keeps of it.
#[derive(Debug, thiserror::Error)]
#[error("{text}")]
struct Cause {
    text: String,
    #[source]
    source: Option<Box<Cause>>,
}

/// Classifies a foreign error at the call site, keeping it as the cause.
///
/// Each makes a new error of its kind whose message is `message`. On a result whose error is a
/// [`ConnectorError`] already, that error becomes only the cause, without its kind, code, limit
/// or hint: name its subject with [`ContextExt::at`] instead, and give it another kind with
/// [`ConnectorError::with_kind`].
pub trait ResultExt<T> {
    /// Classifies the error as [`ConnectorErrorKind::Config`].
    fn config(self, message: impl Into<String>) -> Result<T>;
    /// Classifies the error as [`ConnectorErrorKind::Auth`].
    fn auth(self, message: impl Into<String>) -> Result<T>;
    /// Classifies the error as [`ConnectorErrorKind::Transient`].
    fn transient(self, message: impl Into<String>) -> Result<T>;
    /// Classifies the error as [`ConnectorErrorKind::Data`].
    fn data(self, message: impl Into<String>) -> Result<T>;
    /// Classifies the error as [`ConnectorErrorKind::Unsupported`].
    fn unsupported(self, message: impl Into<String>) -> Result<T>;
    /// Classifies the error as [`ConnectorErrorKind::Internal`].
    fn internal(self, message: impl Into<String>) -> Result<T>;
}

impl<T, E: StdError + Send + Sync + 'static> ResultExt<T> for std::result::Result<T, E> {
    fn config(self, message: impl Into<String>) -> Result<T> {
        classify(self, ConnectorErrorKind::Config, message)
    }

    fn auth(self, message: impl Into<String>) -> Result<T> {
        classify(self, ConnectorErrorKind::Auth, message)
    }

    fn transient(self, message: impl Into<String>) -> Result<T> {
        classify(self, ConnectorErrorKind::Transient, message)
    }

    fn data(self, message: impl Into<String>) -> Result<T> {
        classify(self, ConnectorErrorKind::Data, message)
    }

    fn unsupported(self, message: impl Into<String>) -> Result<T> {
        classify(self, ConnectorErrorKind::Unsupported, message)
    }

    fn internal(self, message: impl Into<String>) -> Result<T> {
        classify(self, ConnectorErrorKind::Internal, message)
    }
}

fn classify<T, E: StdError + Send + Sync + 'static>(
    result: std::result::Result<T, E>,
    kind: ConnectorErrorKind,
    message: impl Into<String>,
) -> Result<T> {
    result.map_err(|error| ConnectorError::new(kind, message).with_source(error))
}

/// Names the subject of the error a connector's own result holds, keeping what classifies it.
///
/// Its method is `at`, not `context`: `anyhow::Context`, `eyre::WrapErr` and `snafu::ResultExt`
/// each give every result whose error is a std error a `context`, and a connector reporting with
/// one of them beside this crate would have two to choose from. On the error itself,
/// [`ConnectorError::context`] does the same, which none of them reaches.
///
/// ```
/// use nurt_connector::prelude::*;
/// use nurt_connector::{LIMIT_EXCEEDED, LimitExceeded};
///
/// let limit = LimitExceeded { name: "row bytes", limit: 64, actual: 100 };
/// let failed: Result<()> = Err(ConnectorError::exceeds(limit));
/// let error = failed.at("table orders").unwrap_err();
/// assert_eq!((error.code(), error.limit()), (Some(LIMIT_EXCEEDED), Some(limit)));
/// ```
///
/// It is sealed: a connector's own result, `Result<T, ConnectorError>`, has it, and nothing else
/// may.
///
/// ```compile_fail
/// use nurt_connector::ContextExt;
///
/// struct Mine;
///
/// impl ContextExt<()> for Mine {
///     fn at(self, _: impl std::fmt::Display) -> nurt_connector::Result<()> {
///         Ok(())
///     }
///
///     fn at_with<S: std::fmt::Display>(self, _: impl FnOnce() -> S) -> nurt_connector::Result<()> {
///         Ok(())
///     }
/// }
/// ```
pub trait ContextExt<T>: sealed::OwnResult {
    /// The result, its error named `subject` as [`ConnectorError::context`] names it.
    fn at(self, subject: impl fmt::Display) -> Result<T>;

    /// The result, its error named by the subject `subject` makes, which it calls only where
    /// the result failed: a path that succeeds over and over formats no subject.
    ///
    /// ```
    /// use nurt_connector::prelude::*;
    ///
    /// let table = "orders";
    /// let failed: Result<()> = Err(ConnectorError::data("refused"));
    /// let error = failed.at_with(|| format!("table {}", in_quotes(table))).unwrap_err();
    /// assert_eq!(error.to_string(), r#"table "orders": refused"#);
    /// ```
    fn at_with<S: fmt::Display>(self, subject: impl FnOnce() -> S) -> Result<T>;
}

impl<T> ContextExt<T> for Result<T> {
    fn at(self, subject: impl fmt::Display) -> Result<T> {
        self.map_err(|error| error.context(subject))
    }

    fn at_with<S: fmt::Display>(self, subject: impl FnOnce() -> S) -> Result<T> {
        self.map_err(|error| error.context(subject()))
    }
}
