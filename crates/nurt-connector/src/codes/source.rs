//! The codes of a source's reads: the cursors they resume from, the streams they name, and what
//! they push.

use super::{By, Code};
use crate::ConnectorErrorKind as K;

/// The code of the `Config` error for a cursor in another format than its stream reads, as a
/// stream's state may carry from a source whose format has changed since: never a silent
/// restart.
///
/// Its user resets the stream, so a new full read starts it again.
pub const CURSOR_VERSION: &str = "cursor_version";

/// The code of the `Data` error for a cursor its stream cannot resume from, as a stream's state
/// may carry: one in its stream's format that does not decode, which the SDK refuses quoting
/// nothing of it, or one that decodes but that no read of its partition sends, which its source
/// refuses.
///
/// Its user resets the stream, so a new full read starts it again.
pub const CURSOR_INVALID: &str = "cursor_invalid";

/// The code of the `Data` error a read fails with where it is asked to start from a cursor its
/// source cannot have issued, as one beyond everything the source holds, before it sends
/// anything: [`ConnectorError::cursor_unissued`](crate::ConnectorError::cursor_unissued) makes
/// it.
///
/// Its user resets the stream, so a new full read starts it again.
pub const CURSOR_UNISSUED: &str = "cursor_unissued";

/// The code of the `Data` error a source reports where it no longer holds what a read would
/// resume from, as a log whose retention dropped it:
/// [`ConnectorError::retention_lost`](crate::ConnectorError::retention_lost) makes it.
///
/// Its user resets the stream, so a new full read starts it again, and keeps what the source
/// reads longer.
pub const RETENTION_LOST: &str = "retention_lost";

/// The code of the `Config` error for a read or a plan of a stream the source's catalog does not
/// hold, which only a fault of the engine's asks for.
///
/// Its user reports it, with the run's report.
pub const UNKNOWN_STREAM: &str = "unknown_stream";

/// The code of the `Data` error refusing a push of rows as JSON one of which is not an object,
/// sending nothing.
///
/// It is the source's fault, which its user reports.
pub const JSON_NOT_OBJECT: &str = "json_not_object";

/// The code of the `Data` error refusing a change batch whose op, sequence or unchanged columns
/// are missing or malformed, which the engine checks each one a source pushes for.
///
/// It is the source's fault, which its user reports.
pub const CHANGE_BATCH: &str = "change_batch";

/// The code of the `Internal` error for a checkpoint answering a barrier the engine never asked
/// for.
///
/// It is the source's fault, which its user reports.
pub const BARRIER_UNREQUESTED: &str = "barrier_unrequested";

/// The code of the `Unsupported` error a source refuses to tell where it stands outside the
/// engine with, where it does not, as certification asks of one.
///
/// Certification marks what needs it inapplicable; nothing is for its user to mend.
pub const ACKNOWLEDGED: &str = "acknowledged";

/// The codes of this part, as [`ALL`](super::ALL) lists them.
pub(super) const LISTED: &[Code] = &[
    Code::new(CURSOR_VERSION, &[K::Config], &[By::Source]),
    Code::new(CURSOR_INVALID, &[K::Data], &[By::Source, By::Connector]),
    Code::new(CURSOR_UNISSUED, &[K::Data], &[By::Connector]),
    Code::new(RETENTION_LOST, &[K::Data], &[By::Connector]),
    Code::new(UNKNOWN_STREAM, &[K::Config], &[By::Source]),
    Code::new(JSON_NOT_OBJECT, &[K::Data], &[By::Rows]),
    Code::new(CHANGE_BATCH, &[K::Data], &[By::Changes]),
    Code::new(BARRIER_UNREQUESTED, &[K::Internal], &[By::Source]),
    Code::new(ACKNOWLEDGED, &[K::Unsupported], &[By::Certify]),
];
