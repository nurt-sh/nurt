//! Every code the SDK gives a connector's error, and every code it names for a connector to give,
//! each with the kinds of error it comes in and who gives it.
//!
//! A code names one failure for as long as the SDK has it, and each constant is named after its
//! text. A connector gives one of these where it means the failure, so every connector says it
//! alike, and its own code, as `search_path_overridden`, for a failure none of them names; a host
//! keeps each of these as it is ([`ConnectorError::received`](crate::ConnectorError::received)).
//!
//! [`ALL`] lists them, and [`given_by`] answers which reach a connector: those the SDK gives on its
//! behalf where it uses a part of the SDK, beside those it gives itself.
//!
//! ```
//! use nurt_connector::codes::{self, By, Code};
//!
//! // What the SDK gives a source on its behalf, as it parses its configuration and reads.
//! let parts = [By::Config, By::Source];
//! let given: Vec<&str> = codes::given_by(&parts).map(Code::text).collect();
//! assert!(given.contains(&codes::CONFIG_INVALID) && given.contains(&codes::CURSOR_VERSION));
//! // A connection's codes are named for a connector to give, and given by none of these.
//! assert!(!given.contains(&codes::CONNECTION_LOST));
//! ```

mod config;
mod connection;
mod destination;
mod protocol;
mod source;
#[cfg(test)]
mod tests;
mod values;

use crate::ConnectorErrorKind;

pub use config::{
    COLUMN_MISSING, CONFIG_INVALID, DATABASE_MISSING, PARTITION_ID_INVALID, PERMISSION_DENIED,
    SCHEMA_MISSING, STREAM_NAME_INVALID, TABLE_MISSING,
};
pub use connection::{
    CONNECTION_LOST, DEADLOCK, DISK_FULL, LOCK_TIMEOUT, LOGIN_FAILED, LOGIN_METHOD_REFUSED,
    OUT_OF_RESOURCES, SERIALIZATION_FAILED, SERVER_ENCODING_UNSUPPORTED, SERVER_READ_ONLY,
    STATEMENT_STALE, STATEMENT_TIMEOUT, TLS_HANDSHAKE_FAILED, TLS_UNAVAILABLE, TLS_UNTRUSTED,
    TOO_MANY_CONNECTIONS, TRANSACTION_TIMEOUT,
};
pub use destination::{
    COLUMN_NAME_RESERVED, COLUMN_UNSTAGED, COMMIT_STALE, DELETION_UNTIMED, FLAG_ON_KEY,
    FLAG_ON_MISSING_COLUMN, FLAGS_INVALID, MERGE_KEY_INVALID, MERGE_KEY_MISSING, MERGE_KEY_NULL,
    OP_INVALID, PUBLISHED, SCHEMA_CONFLICT, SEQUENCE_MISSING, TABLE_NAME_CLASH,
    TABLE_NAME_RESERVED, TABLE_OWNED, TABLE_UNOWNED, TYPE_UNCONVERTIBLE, VALUE_UNHOLDABLE,
};
pub use protocol::{
    CONFIGURE_REPEATED, CONNECTOR_LOST, DEADLINE_EXCEEDED, HANDSHAKE_REPEATED, HOST_CODES,
    INVALID_CODE, INVALID_MESSAGE, LIMIT_BELOW_MINIMUM, MALFORMED_FRAME, NO_HANDSHAKE,
    NO_SESSION, NOT_CONFIGURED, PROTOCOL_VERSION, ROLE, TLS, TRANSPORT, UNENCODABLE_BATCH,
    UNSENDABLE_TYPE,
};
pub use source::{
    ACKNOWLEDGED, BARRIER_UNREQUESTED, CHANGE_BATCH, CURSOR_INVALID, CURSOR_UNISSUED,
    CURSOR_VERSION, JSON_NOT_OBJECT, RETENTION_LOST, UNKNOWN_STREAM,
};
pub use values::{
    LIMIT_EXCEEDED, TEXT_UNSTORABLE, TYPE_UNSTORABLE, VALUE_OUT_OF_RANGE, VALUE_REFUSED,
    VALUE_UNREPRESENTABLE,
};

/// Who gives a code: the connector itself, a part of the SDK on its behalf, or its host.
///
/// A connector's guide lists what reaches its user: the codes it gives itself, and those
/// [`given_by`] the parts of the SDK it uses.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum By {
    /// The connector itself: the SDK names the code, and gives it only where the connector asks,
    /// with [`with_code`](crate::ConnectorError::with_code), or with a constructor of its own,
    /// as [`retention_lost`](crate::ConnectorError::retention_lost).
    Connector,
    /// Every connector the SDK adapts, as [`parse_config`](crate::parse_config) reads its
    /// configuration.
    Config,
    /// Every source the SDK adapts, as it decodes the cursors a read resumes from, finds the
    /// stream a call names, answers barriers and sends a read's batches.
    Source,
    /// A source that pushes rows as JSON, with [`Emitter::rows`](crate::Emitter::rows).
    Rows,
    /// A source that pushes change batches, which the engine checks as
    /// [`validate_change_batch`](crate::validate_change_batch) does.
    Changes,
    /// A destination that answers its commits with a [`Fence`](crate::Fence).
    Fence,
    /// A destination whose statements the `sqlgen` feature's planner makes.
    Sqlgen,
    /// A destination that merges rows by key with the `merge` feature.
    Merge,
    /// A served connector, refusing what its host sent that the protocol does not allow.
    Serve,
    /// A connector certification asks to read back what it published, or to tell where it
    /// stands, which it cannot.
    Certify,
    /// The connector's host, of a call into the connector or its connection: never the connector.
    Host,
}

/// A code the SDK gives or names: its text, the kinds of error that carry it, and who gives it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Code {
    text: &'static str,
    kinds: &'static [ConnectorErrorKind],
    by: &'static [By],
}

impl Code {
    /// The code `text`, carried by errors of `kinds` that `by` give.
    pub(crate) const fn new(
        text: &'static str,
        kinds: &'static [ConnectorErrorKind],
        by: &'static [By],
    ) -> Self {
        Self { text, kinds, by }
    }

    /// The code's text, as an error carries it: one of this module's constants.
    pub const fn text(&self) -> &'static str {
        self.text
    }

    /// The kinds of error that carry it, at least one, the kind it comes in most often first.
    pub const fn kinds(&self) -> &'static [ConnectorErrorKind] {
        self.kinds
    }

    /// Who gives it, at least one.
    pub const fn by(&self) -> &'static [By] {
        self.by
    }

    /// Whether any of `parts` gives it.
    pub fn is_given_by(&self, parts: &[By]) -> bool {
        self.by.iter().any(|by| parts.contains(by))
    }
}

/// Every code of this module, each once.
pub const ALL: &[Code] = &joined();

/// The codes any of `parts` gives, in the order [`ALL`] lists them: given
/// [`Connector`](By::Connector), those a connector gives itself, and given the parts of the SDK a
/// connector uses, those that reach it on its behalf.
pub fn given_by(parts: &[By]) -> impl Iterator<Item = &'static Code> {
    ALL.iter().filter(move |code| code.is_given_by(parts))
}

/// Whether the SDK names `code`, which a host then keeps as it is: a code is a name the engine
/// branches on, which says nothing of what a connector was sent.
pub(crate) fn published(code: &str) -> bool {
    ALL.iter().any(|listed| listed.text == code)
}

/// The codes of each part of this module, in the order [`ALL`] lists them.
const PARTS: [&[Code]; 6] = [
    config::LISTED,
    values::LISTED,
    connection::LISTED,
    source::LISTED,
    destination::LISTED,
    protocol::LISTED,
];

/// How many codes [`PARTS`] list together.
const COUNT: usize = {
    let (mut count, mut part) = (0, 0);
    while part < PARTS.len() {
        count += PARTS[part].len();
        part += 1;
    }
    count
};

/// The codes of [`PARTS`], one part after another.
const fn joined() -> [Code; COUNT] {
    let mut all = [PARTS[0][0]; COUNT];
    let (mut at, mut part) = (0, 0);
    while part < PARTS.len() {
        let mut index = 0;
        while index < PARTS[part].len() {
            all[at] = PARTS[part][index];
            at += 1;
            index += 1;
        }
        part += 1;
    }
    all
}
