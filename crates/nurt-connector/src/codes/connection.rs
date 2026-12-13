//! The codes of a connector's connection to its system, and of the server at its other end: what
//! a connector to a database or a service meets whatever its system, named once so each
//! connector refuses alike.
//!
//! The SDK gives none of them: a connector classifies its system's failure where it meets it,
//! as one of these, of the kind each says, with [`with_code`](crate::ConnectorError::with_code).

use super::{By, Code};
use crate::ConnectorErrorKind as K;

/// The code of the `Transient` error for a connection that was lost, never made within its
/// timeout, or ended by its server, as one shutting down or starting.
///
/// A retry mends it; where it lasts, its user checks the host, the port and the network between.
pub const CONNECTION_LOST: &str = "connection_lost";

/// The code of the `Auth` error for a login its server refused: a wrong password, or credentials
/// the server admits no login with, told without the user or the database it logs in as.
///
/// Its user checks the credentials and what the server admits.
pub const LOGIN_FAILED: &str = "login_failed";

/// The code of the `Auth` error for a server that asked for a way of logging in the
/// configuration does not allow, as a password sent in the clear.
///
/// Its user makes the server take a way the configuration allows, or allows the way it asks for.
pub const LOGIN_METHOD_REFUSED: &str = "login_method_refused";

/// The code of the `Config` error for a server whose certificate does not verify: against the
/// roots it is checked against, or for the host name dialled.
///
/// Its user names the roots that sign it, and reaches the server by a name its certificate
/// holds.
pub const TLS_UNTRUSTED: &str = "tls_untrusted";

/// The code of the `Config` error for a server that offers no TLS where the configuration
/// requires it.
///
/// Its user turns the server's TLS on.
pub const TLS_UNAVAILABLE: &str = "tls_unavailable";

/// The code of the `Config` error for a TLS handshake that failed for a reason other than the
/// server's certificate: the server refused the client's certificate, or shares no protocol
/// version with the connector.
///
/// Its user presents a certificate the server's roots sign.
pub const TLS_HANDSHAKE_FAILED: &str = "tls_handshake_failed";

/// The code of the error for a server that holds as many connections as it allows: `Transient`,
/// or `RateLimited` with the wait the connector knows to ask for.
///
/// A retry mends it; where it lasts, its user lowers the connections the connector opens, or
/// raises the server's limit.
pub const TOO_MANY_CONNECTIONS: &str = "too_many_connections";

/// The code of the `Transient` error for a server out of a resource other than its disk or its
/// connections: its memory, the memory it keeps locks in, or a limit it is configured with.
///
/// A retry mends it; where it lasts, its user lowers what the connector asks at once, or gives
/// the server more.
pub const OUT_OF_RESOURCES: &str = "out_of_resources";

/// The code of the `Transient` error for a server whose disk is full.
///
/// Its user frees the server's disk.
pub const DISK_FULL: &str = "disk_full";

/// The code of the `Config` error for a server whose database stores text in an encoding the
/// connector does not read or write, as one other than UTF-8.
///
/// Its user reads or loads a database that stores text in an encoding the connector takes.
pub const SERVER_ENCODING_UNSUPPORTED: &str = "server_encoding_unsupported";

/// The code of the `Transient` error for a server that takes no write, as a standby does until
/// it is promoted.
///
/// A retry mends it once the server takes writes; its user points the connector at the primary.
pub const SERVER_READ_ONLY: &str = "server_read_only";

/// The code of the `Transient` error for a lock another holder kept for the whole of the wait
/// its connector allows, as a statement's lock past its session's timeout.
///
/// A retry mends it; where it lasts, its user raises the timeout, or keeps what holds the lock
/// apart from the connector's work.
pub const LOCK_TIMEOUT: &str = "lock_timeout";

/// The code of the `Transient` error for a statement that ran longer than its session allows,
/// or one its server cancelled.
///
/// A retry mends it; where it lasts, its user raises the timeout.
pub const STATEMENT_TIMEOUT: &str = "statement_timeout";

/// The code of the `Transient` error for a transaction that ran longer than its server allows a
/// whole one.
///
/// A retry mends it; where it lasts, its user raises the server's timeout, or unsets it.
pub const TRANSACTION_TIMEOUT: &str = "transaction_timeout";

/// The code of the `Transient` error for a transaction its server aborted to break a deadlock.
///
/// A retry mends it.
pub const DEADLOCK: &str = "deadlock";

/// The code of the `Transient` error for a transaction its server aborted so that another could
/// go on, as a serializable one that conflicts with another.
///
/// A retry mends it.
pub const SERIALIZATION_FAILED: &str = "serialization_failed";

/// The code of the `Transient` error for a statement its connection kept prepared that no longer
/// fits what it was prepared against, as a table altered since: a new attempt prepares it
/// again.
///
/// A retry mends it.
pub const STATEMENT_STALE: &str = "statement_stale";

/// The codes of this part, as [`ALL`](super::ALL) lists them.
pub(super) const LISTED: &[Code] = &[
    Code::new(CONNECTION_LOST, &[K::Transient], &[By::Connector]),
    Code::new(LOGIN_FAILED, &[K::Auth], &[By::Connector]),
    Code::new(LOGIN_METHOD_REFUSED, &[K::Auth], &[By::Connector]),
    Code::new(TLS_UNTRUSTED, &[K::Config], &[By::Connector]),
    Code::new(TLS_UNAVAILABLE, &[K::Config], &[By::Connector]),
    Code::new(TLS_HANDSHAKE_FAILED, &[K::Config], &[By::Connector]),
    Code::new(
        TOO_MANY_CONNECTIONS,
        &[K::Transient, K::RateLimited],
        &[By::Connector],
    ),
    Code::new(OUT_OF_RESOURCES, &[K::Transient], &[By::Connector]),
    Code::new(DISK_FULL, &[K::Transient], &[By::Connector]),
    Code::new(SERVER_ENCODING_UNSUPPORTED, &[K::Config], &[By::Connector]),
    Code::new(SERVER_READ_ONLY, &[K::Transient], &[By::Connector]),
    Code::new(LOCK_TIMEOUT, &[K::Transient], &[By::Connector]),
    Code::new(STATEMENT_TIMEOUT, &[K::Transient], &[By::Connector]),
    Code::new(TRANSACTION_TIMEOUT, &[K::Transient], &[By::Connector]),
    Code::new(DEADLOCK, &[K::Transient], &[By::Connector]),
    Code::new(SERIALIZATION_FAILED, &[K::Transient], &[By::Connector]),
    Code::new(STATEMENT_STALE, &[K::Transient], &[By::Connector]),
];
