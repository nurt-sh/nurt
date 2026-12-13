//! The codes the protocol gives its own failures, and those a host gives its findings about a
//! connection: what an end sends that the other refuses, and what the host meets in calling a
//! connector.
//!
//! Each is a fault of the SDK, of the host or of the transport between them, which no guide of a
//! connector's lists: its user reports it, with the run's report.

use super::{By, Code};
use crate::ConnectorErrorKind as K;

/// The code an error goes by in place of the code its connector chose where that is not one it
/// may use, or holds what its host shows nothing of; the error keeps its kind.
pub const INVALID_CODE: &str = "invalid_code";

/// The code of the `Internal` error for a message the protocol does not allow where it came, from
/// a connector or a host.
pub const INVALID_MESSAGE: &str = "invalid_message";

/// The code of the `Unsupported` error for a handshake at a major version of the protocol the
/// other end does not speak.
pub const PROTOCOL_VERSION: &str = "protocol_version";

/// The code of the `Unsupported` error for a handshake that names a role the connector does not
/// serve, or none.
pub const ROLE: &str = "role";

/// The code of the `Internal` error for a handshake on a connection that already had its own.
pub const HANDSHAKE_REPEATED: &str = "handshake_repeated";

/// The code of the `Internal` error for a call on a connection that has had no handshake.
pub const NO_HANDSHAKE: &str = "no_handshake";

/// The code of the `Internal` error for a call into a connector not yet configured.
pub const NOT_CONFIGURED: &str = "not_configured";

/// The code of the `Internal` error for a configuration of a connection already configured.
pub const CONFIGURE_REPEATED: &str = "configure_repeated";

/// The code of the `Internal` error for a call on a destination's session that is not open:
/// closed, or never opened.
pub const NO_SESSION: &str = "no_session";

/// The code of the `Internal` error for a frame the other end sent malformed.
pub const MALFORMED_FRAME: &str = "malformed_frame";

/// The code of the `Unsupported` error for a batch of a type the protocol cannot carry, as a
/// dictionary of dictionaries.
pub const UNSENDABLE_TYPE: &str = "unsendable_type";

/// The code of the `Internal` error for a batch its own sender could not encode.
pub const UNENCODABLE_BATCH: &str = "unencodable_batch";

/// The code of the `Unsupported` error refusing a handshake whose peer set a limit below the
/// protocol's minimum, which carries the limit.
pub const LIMIT_BELOW_MINIMUM: &str = nurt_wire::limits::LIMIT_BELOW_MINIMUM;

/// The code a transport failure with no error in its details goes by, `Transient` where a retry
/// may mend it.
pub const TRANSPORT: &str = "transport";

/// The code of the `Transient` error a call fails with once the connector stops answering its
/// host's heartbeats.
pub const CONNECTOR_LOST: &str = "connector_lost";

/// The code of the error a TLS handshake between a host and its connector fails with:
/// `Transient`, or `Auth` where a certificate is refused.
pub const TLS: &str = "tls";

/// The code of the `Transient` error a call into a connector fails with once it takes longer than
/// its deadline.
pub const DEADLINE_EXCEEDED: &str = "deadline_exceeded";

/// The codes a host gives its own findings about a connection, which no connector may claim.
pub const HOST_CODES: &[&str] = &[CONNECTOR_LOST, DEADLINE_EXCEEDED, TLS, TRANSPORT];

/// Every kind of error, which [`INVALID_CODE`] keeps.
const EVERY_KIND: &[K] = &[
    K::Config,
    K::Auth,
    K::Transient,
    K::RateLimited,
    K::Data,
    K::Unsupported,
    K::Fenced,
    K::Stopped,
    K::Internal,
];

/// The codes of this part, as [`ALL`](super::ALL) lists them.
pub(super) const LISTED: &[Code] = &[
    Code::new(INVALID_CODE, EVERY_KIND, &[By::Host]),
    Code::new(INVALID_MESSAGE, &[K::Internal], &[By::Serve, By::Host]),
    Code::new(PROTOCOL_VERSION, &[K::Unsupported], &[By::Serve, By::Host]),
    Code::new(ROLE, &[K::Unsupported], &[By::Serve]),
    Code::new(HANDSHAKE_REPEATED, &[K::Internal], &[By::Serve]),
    Code::new(NO_HANDSHAKE, &[K::Internal], &[By::Serve]),
    Code::new(NOT_CONFIGURED, &[K::Internal], &[By::Serve]),
    Code::new(CONFIGURE_REPEATED, &[K::Internal], &[By::Serve]),
    Code::new(NO_SESSION, &[K::Internal], &[By::Serve]),
    Code::new(MALFORMED_FRAME, &[K::Internal], &[By::Serve, By::Host]),
    Code::new(
        UNSENDABLE_TYPE,
        &[K::Unsupported],
        &[By::Source, By::Serve, By::Host],
    ),
    Code::new(
        UNENCODABLE_BATCH,
        &[K::Internal],
        &[By::Source, By::Serve, By::Host],
    ),
    Code::new(
        LIMIT_BELOW_MINIMUM,
        &[K::Unsupported],
        &[By::Serve, By::Host],
    ),
    Code::new(TRANSPORT, &[K::Transient, K::Internal], &[By::Host]),
    Code::new(CONNECTOR_LOST, &[K::Transient], &[By::Host]),
    Code::new(TLS, &[K::Transient, K::Auth], &[By::Host]),
    Code::new(DEADLINE_EXCEEDED, &[K::Transient], &[By::Host]),
];
