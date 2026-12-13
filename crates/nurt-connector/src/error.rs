//! The error type every connector returns.

mod limit;
mod optional;
#[cfg(test)]
mod tests;

use std::error::Error as StdError;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use crate::codes;
use crate::id::IdError;
pub use limit::{LimitExceeded, Signed, Unsigned};
pub use optional::{IntoCode, IntoHint};

/// A connector result.
pub type Result<T, E = ConnectorError> = std::result::Result<T, E>;

/// What kind of failure a [`ConnectorError`] reports; the engine decides retries from it.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConnectorErrorKind {
    /// The configuration is invalid or refers to something that does not exist.
    Config,
    /// Credentials are missing or wrong, or lack a permission the connector needs for what it
    /// was asked: a failure mended by what its credentials are granted, not by its configuration.
    ///
    /// A policy that shows its credentials less than the whole of what they read, as row-level
    /// security binding a database role does, is such a lack, coded [`codes::PERMISSION_DENIED`].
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

mod sealed {
    /// What [`ContextExt`](super::ContextExt) is sealed by: a connector's own result.
    pub trait OwnResult {}

    impl<T> OwnResult for super::Result<T> {}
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
/// 1. [`codes::LIMIT_EXCEEDED`]: a size or a count beyond a numeric limit, as a row's bytes beyond
///    what a batch or the destination holds; [`exceeds`](Self::exceeds) makes it, with the limit.
/// 2. [`codes::TYPE_UNSTORABLE`]: a batch's column of an Arrow type its table's column does not
///    hold when the batch is written.
/// 3. [`codes::TEXT_UNSTORABLE`]: text holding a character the destination's text does not store.
/// 4. [`codes::VALUE_OUT_OF_RANGE`]: a value beyond the range its column holds.
/// 5. [`codes::VALUE_UNREPRESENTABLE`]: a value within that range its column would hold only as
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
/// - [`codes::SCHEMA_MISSING`], [`codes::TABLE_MISSING`] and [`codes::COLUMN_MISSING`]: a schema,
///   a table or a column its system does not hold, a [`Config`](ConnectorErrorKind::Config) error;
/// - [`codes::PERMISSION_DENIED`]: what its credentials may not do, an
///   [`Auth`](ConnectorErrorKind::Auth) error;
/// - [`codes::STREAM_NAME_INVALID`]: what a source would read as a stream whose name no
///   [`StreamName`](crate::StreamName) takes, which
///   [`stream_name_invalid`](Self::stream_name_invalid) refuses, and
///   [`codes::PARTITION_ID_INVALID`] what it would read as a partition whose name no
///   [`PartitionId`](crate::PartitionId) takes, which
///   [`partition_id_invalid`](Self::partition_id_invalid) refuses;
/// - [`codes::LIMIT_EXCEEDED`]: a configured value beyond a limit, which
///   [`config_exceeds`](Self::config_exceeds) makes.
///
/// # Codes
///
/// [`codes`](crate::codes) holds every code the SDK gives an error on a connector's behalf, and
/// every code it names for a connector to give, as its connection's: each documented with its
/// kind, what it means and what its user does, and listed with who gives it.
#[derive(Debug, thiserror::Error)]
#[error("{message}")]
pub struct ConnectorError {
    kind: ConnectorErrorKind,
    // The texts are boxed, so a `Result` of one stays within clippy's `result_large_err`.
    message: Box<str>,
    /// The bytes the message starts with that name its subject, none where it is 0: a subject is
    /// kept in the message, where it shows, so it takes no field of its own.
    subject_end: u32,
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
            subject_end: 0,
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

    /// A data error coded [`codes::RETENTION_LOST`]: the source no longer holds what a read would
    /// resume from, as a log whose retention dropped it.
    pub fn retention_lost(message: impl Into<String>) -> Self {
        Self::data(message).with_code(codes::RETENTION_LOST)
    }

    /// A data error coded [`codes::CURSOR_UNISSUED`]: the read was asked to start from a cursor the
    /// source cannot have issued, which it must refuse before it sends anything.
    pub fn cursor_unissued(message: impl Into<String>) -> Self {
        Self::data(message).with_code(codes::CURSOR_UNISSUED)
    }

    /// The error emitting returns once the engine has asked the connector to stop.
    pub fn stopped() -> Self {
        Self::new(
            ConnectorErrorKind::Stopped,
            "the engine asked the connector to stop",
        )
    }

    /// A [`ConnectorErrorKind::Data`] error for a value over a limit, coded
    /// [`codes::LIMIT_EXCEEDED`], which carries the limit; [`context`](Self::context) names what
    /// passed it.
    pub fn exceeds(limit: LimitExceeded) -> Self {
        let message = format!(
            "{} is {}, over the limit of {}",
            limit.name, limit.actual, limit.limit
        );
        Self {
            limit: Some(limit),
            ..Self::data(message).with_code(codes::LIMIT_EXCEEDED)
        }
    }

    /// A [`ConnectorErrorKind::Config`] error for a configured value over a limit, coded
    /// [`codes::LIMIT_EXCEEDED`], which carries the limit as [`exceeds`](Self::exceeds) does.
    pub fn config_exceeds(limit: LimitExceeded) -> Self {
        Self {
            kind: ConnectorErrorKind::Config,
            ..Self::exceeds(limit)
        }
    }

    /// The [`ConnectorErrorKind::Config`] error coded [`codes::STREAM_NAME_INVALID`] refusing what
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
    /// use nurt_connector::codes;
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
    /// let coded = (error.code(), error.hint());
    /// assert_eq!(coded, (Some(codes::STREAM_NAME_INVALID), Some(hint)));
    /// let said = concat!(
    ///     r#"table "public"."left\u{202e}right": no stream takes its name: "#,
    ///     r#"stream name contains "\u{202e}", which is not allowed"#,
    /// );
    /// assert_eq!(error.to_string(), said);
    /// ```
    pub fn stream_name_invalid(subject: impl fmt::Display, refused: IdError) -> Self {
        Self::name_refused(
            "no stream takes its name",
            codes::STREAM_NAME_INVALID,
            refused,
        )
        .with_subject(subject)
    }

    /// The [`ConnectorErrorKind::Config`] error coded [`codes::PARTITION_ID_INVALID`] refusing what
    /// `subject` names, whose name no [`PartitionId`](crate::PartitionId) takes, its message
    /// saying why as `refused` does, which stays its cause, as
    /// [`stream_name_invalid`](Self::stream_name_invalid) refuses a stream's: a name past
    /// [`MAX_PARTITION_ID_BYTES`](crate::limits::MAX_PARTITION_ID_BYTES) carries that
    /// [`limit`](Self::limit).
    ///
    /// ```
    /// use nurt_connector::prelude::*;
    /// use nurt_connector::{PartitionId, codes};
    ///
    /// let file = "orders\u{202e}.jsonl";
    /// let error = PartitionId::parse(file)
    ///     .map_err(|refused| {
    ///         ConnectorError::partition_id_invalid(format!("file {}", in_quotes(file)), refused)
    ///     })
    ///     .unwrap_err();
    /// assert_eq!(error.code(), Some(codes::PARTITION_ID_INVALID));
    /// ```
    pub fn partition_id_invalid(subject: impl fmt::Display, refused: IdError) -> Self {
        Self::name_refused(
            "no partition takes its name",
            codes::PARTITION_ID_INVALID,
            refused,
        )
        .with_subject(subject)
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

    /// The [`ConnectorErrorKind::Config`] error coded [`codes::TABLE_OWNED`] a destination answers
    /// when a pipeline refers to `table`, which the pipeline `owner` created.
    pub fn table_owned(table: &str, owner: &str) -> Self {
        Self::config(format!("table {table} belongs to pipeline {owner}"))
            .with_code(codes::TABLE_OWNED)
    }

    /// Attaches a stable machine code: the SDK's where one means the failure, as
    /// [`codes::PERMISSION_DENIED`] or [`codes::LOCK_TIMEOUT`], else the connector's own, such as
    /// `search_path_overridden`.
    ///
    /// It takes an [`Option`] of a code as readily, so a code only some failures have is given in
    /// one call; `None` is no code, and the error keeps the code it has, if any.
    #[must_use]
    pub fn with_code(mut self, code: impl IntoCode) -> Self {
        if let Some(code) = optional::code(code) {
            self.code = Some(code);
        }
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
    /// use nurt_connector::{ConnectorError, ConnectorErrorKind, codes};
    ///
    /// let refused = ConnectorError::internal("0A000: cached plan must not change result type")
    ///     .with_hint("connect again");
    /// let stale = refused
    ///     .context("a statement kept prepared on its connection")
    ///     .with_kind(ConnectorErrorKind::Transient)
    ///     .with_code(codes::STATEMENT_STALE);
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
    /// A hint that gives a statement to run writes it as its system reads it, naming what its
    /// user may see as that system's own syntax quotes a name, never with
    /// [`in_quotes`](crate::in_quotes), which quotes a name in a message. What must never be
    /// shown, as a role's name, which is a part of the credentials, it leaves as a placeholder in
    /// angle brackets:
    ///
    /// ```
    /// use nurt_connector::{ConnectorError, codes};
    ///
    /// let hint = r#"GRANT USAGE ON SCHEMA "sales" TO <role>"#;
    /// let error = ConnectorError::auth(r#"schema "sales": the role lacks USAGE on it"#)
    ///     .with_code(codes::PERMISSION_DENIED)
    ///     .with_hint(hint);
    /// assert_eq!(error.hint(), Some(hint));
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
        if let Some(hint) = optional::hint(hint) {
            self.hint = Some(hint);
        }
        self
    }

    /// The error with no hint, keeping the rest: where the hint it has no longer says how to mend
    /// it, as once the error is re-kinded as one a retry mends.
    ///
    /// ```
    /// use nurt_connector::{ConnectorError, ConnectorErrorKind};
    ///
    /// let refused = ConnectorError::config("a lock was held").with_hint("grant the role it");
    /// let held = refused.with_kind(ConnectorErrorKind::Transient).without_hint();
    /// assert_eq!(held.hint(), None);
    /// ```
    #[must_use]
    pub fn without_hint(mut self) -> Self {
        self.hint = None;
        self
    }

    /// Sets how long to wait before retrying, as the remote asked: the engine waits so long before
    /// it retries a [`RateLimited`](ConnectorErrorKind::RateLimited) error, and an error of
    /// another kind keeps the wait unread.
    ///
    /// It is how a connector that classifies a refusal as `RateLimited` where it meets it, as its
    /// server's refusal of a connection past its limit, says the wait as well. It takes an
    /// [`Option`] of a wait as readily; `None` is no wait, and the error keeps the wait it has, if
    /// any.
    ///
    /// ```
    /// use std::time::Duration;
    ///
    /// use nurt_connector::{ConnectorError, ConnectorErrorKind, codes};
    ///
    /// let refused = ConnectorError::transient("53300: sorry, too many clients already")
    ///     .with_code(codes::TOO_MANY_CONNECTIONS);
    /// let limited = refused
    ///     .with_kind(ConnectorErrorKind::RateLimited)
    ///     .with_retry_after(Duration::from_secs(5));
    /// assert_eq!(limited.retry_after(), Some(Duration::from_secs(5)));
    /// ```
    #[must_use]
    pub fn with_retry_after(mut self, wait: impl Into<Option<Duration>>) -> Self {
        if let Some(wait) = wait.into() {
            self.retry_after = Some(wait);
        }
        self
    }

    /// Names `subject` before the error's message, `column note: …`, and after the subject
    /// [`with_subject`](Self::with_subject) names, keeping its kind, code, limit, wait, hint and
    /// causes: a connector names where an error arose without making another.
    ///
    /// ```
    /// use nurt_connector::{ConnectorError, LimitExceeded, codes, in_quotes};
    ///
    /// let limit = LimitExceeded::new("row bytes", 64_u64, 100_u64);
    /// let column = in_quotes("note");
    /// let error = ConnectorError::exceeds(limit).context(format_args!("column {column}"));
    /// assert_eq!(error.to_string(), r#"column "note": row bytes is 100, over the limit of 64"#);
    /// assert_eq!((error.code(), error.limit()), (Some(codes::LIMIT_EXCEEDED), Some(limit)));
    /// ```
    #[must_use]
    pub fn context(mut self, subject: impl fmt::Display) -> Self {
        let message = match self.message.split_at_checked(self.subject_len()) {
            Some((named, rest)) if !named.is_empty() => format!("{named}: {subject}{rest}"),
            _ => format!("{subject}: {}", self.message),
        };
        self.message = message.into_boxed_str();
        self
    }

    /// Names `subject`, what the error is about, as `table "orders"`, first, before its message
    /// and what [`context`](Self::context) names, keeping its kind, code, limit, wait, hint and
    /// causes.
    ///
    /// An error is about one subject, and shows it once: one that has a subject, named nearer
    /// where it arose, keeps it, so every layer of a connector may name the table it works on
    /// with no check of what the error already says. Where it arose within the subject, as a
    /// column, is the error's [`context`](Self::context). An empty subject is none.
    ///
    /// ```
    /// use nurt_connector::{ConnectorError, in_quotes};
    ///
    /// let table = format!("table {}", in_quotes("orders"));
    /// let column = format!("column {}", in_quotes("note"));
    /// let refused = ConnectorError::data("holds a NUL").context(column);
    /// let error = refused.with_subject(&table).with_subject(&table);
    /// assert_eq!(error.to_string(), r#"table "orders": column "note": holds a NUL"#);
    /// assert_eq!(error.subject(), Some(table.as_str()));
    /// ```
    #[must_use]
    pub fn with_subject(mut self, subject: impl fmt::Display) -> Self {
        if self.subject_end != 0 {
            return self;
        }
        let subject = subject.to_string();
        if let Ok(end) = u32::try_from(subject.len())
            && end != 0
        {
            self.message = format!("{subject}: {}", self.message).into_boxed_str();
            self.subject_end = end;
        }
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
    /// [`codes::INVALID_CODE`].
    ///
    /// At most [`MAX_ERROR_CAUSES`](crate::limits::MAX_ERROR_CAUSES) causes are kept, as text:
    /// the errors they were are not. Its [`subject`](Self::subject) is kept where the message
    /// kept still starts with it, passed through `scrubbed` and shown alike.
    #[must_use]
    pub fn received(&self, scrubbed: &dyn Fn(String) -> String) -> Self {
        use crate::limits::{MAX_ERROR_CODE_BYTES, MAX_ERROR_TEXT_BYTES};
        let text = |raw: String| crate::text::shown(scrubbed(raw), MAX_ERROR_TEXT_BYTES);
        let causes = self.causes().map(text).collect();
        // A code is a name the engine branches on: rewritten, it would name another.
        let code = self.code.as_deref().map(|code| {
            let kept = codes::published(code) || scrubbed(code.to_owned()) == code;
            let code = if kept { code } else { codes::INVALID_CODE };
            Arc::from(crate::text::shown(code, MAX_ERROR_CODE_BYTES))
        });
        let subject = self.subject().map(|subject| text(subject.to_owned()));
        Self {
            kind: self.kind,
            message: text(self.message.to_string()).into_boxed_str(),
            subject_end: 0,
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
        .subject_at(subject.as_deref().unwrap_or_default())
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
    /// ([`Limit`](crate::limits::Limit)), as `partition id bytes`: a served connector's error of
    /// a limit only the connector names, or the length of a stream's name, reaches its host
    /// without one.
    pub fn limit(&self) -> Option<LimitExceeded> {
        self.limit
    }

    /// How its user may mend the failure, where the connector said.
    pub fn hint(&self) -> Option<&str> {
        self.hint.as_deref()
    }

    /// What the error is about, where it was named with [`with_subject`](Self::with_subject):
    /// the start of its message.
    ///
    /// A host keeps it as it keeps the message, scrubbed, shown and bounded, in process and from
    /// a served connector, whose error carries it as a part of its own: an error reads alike
    /// wherever its connector runs.
    pub fn subject(&self) -> Option<&str> {
        self.message
            .get(..self.subject_len())
            .filter(|subject| !subject.is_empty())
    }

    /// The bytes of the message that name its subject, none where it has none.
    fn subject_len(&self) -> usize {
        usize::try_from(self.subject_end).unwrap_or(0)
    }

    /// The error with `subject` as its subject where its message starts with it and `: `, as a
    /// host finds a subject in a message it kept; as it is where it does not, or `subject` is
    /// empty.
    #[must_use]
    pub(crate) fn subject_at(mut self, subject: &str) -> Self {
        let starts = self
            .message
            .strip_prefix(subject)
            .is_some_and(|rest| rest.starts_with(": "));
        if let Ok(end) = u32::try_from(subject.len())
            && starts
            && end != 0
        {
            self.subject_end = end;
        }
        self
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
/// use nurt_connector::{LimitExceeded, codes};
///
/// let limit = LimitExceeded { name: "row bytes", limit: 64, actual: 100 };
/// let failed: Result<()> = Err(ConnectorError::exceeds(limit));
/// let error = failed.at("table orders").unwrap_err();
/// assert_eq!((error.code(), error.limit()), (Some(codes::LIMIT_EXCEEDED), Some(limit)));
/// ```
///
/// `about` and `about_with` name what the error is about instead, once, as
/// [`ConnectorError::with_subject`] does, so every layer that works on a table may name it.
///
/// It is in the [prelude](crate::prelude), the way a connector reaches its methods: a module that
/// names its imports instead brings it in as `use nurt_connector::ContextExt as _;`.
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
///
///     fn about(self, _: impl std::fmt::Display) -> nurt_connector::Result<()> {
///         Ok(())
///     }
///
///     fn about_with<S: std::fmt::Display>(self, _: impl FnOnce() -> S) -> nurt_connector::Result<()> {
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

    /// The result, its error about `subject`, as [`ConnectorError::with_subject`] names it: once,
    /// where the error names none yet.
    ///
    /// ```
    /// use nurt_connector::prelude::*;
    ///
    /// let table = format!("table {}", in_quotes("orders"));
    /// let failed: Result<()> = Err(ConnectorError::data("refused").with_subject(&table));
    /// let error = failed.about(&table).unwrap_err();
    /// assert_eq!(error.to_string(), r#"table "orders": refused"#);
    /// ```
    fn about(self, subject: impl fmt::Display) -> Result<T>;

    /// The result, its error about the subject `subject` makes, as [`about`](Self::about) names
    /// it, which it calls only where the result failed and its error names no subject yet.
    fn about_with<S: fmt::Display>(self, subject: impl FnOnce() -> S) -> Result<T>;
}

impl<T> ContextExt<T> for Result<T> {
    fn at(self, subject: impl fmt::Display) -> Result<T> {
        self.map_err(|error| error.context(subject))
    }

    fn at_with<S: fmt::Display>(self, subject: impl FnOnce() -> S) -> Result<T> {
        self.map_err(|error| error.context(subject()))
    }

    fn about(self, subject: impl fmt::Display) -> Result<T> {
        self.map_err(|error| error.with_subject(subject))
    }

    fn about_with<S: fmt::Display>(self, subject: impl FnOnce() -> S) -> Result<T> {
        self.map_err(|error| {
            if error.subject().is_some() {
                error
            } else {
                error.with_subject(subject())
            }
        })
    }
}
