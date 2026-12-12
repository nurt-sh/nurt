//! Connector errors on the wire.

use super::types::{duration, std_duration};
use super::{Invalid, v1};
use crate::codes::{HOST_CODES, INVALID_CODE};
use crate::error::{ConnectorError, ConnectorErrorKind, LimitExceeded};

/// `code` where a connector may use it: lower-case letters, digits, `_`, `.` and `-`, within
/// [`MAX_ERROR_CODE_BYTES`](crate::limits::MAX_ERROR_CODE_BYTES), and none of [`HOST_CODES`];
/// otherwise [`INVALID_CODE`].
fn admitted(code: String) -> String {
    let token = |c: char| c.is_ascii_lowercase() || c.is_ascii_digit() || "_.-".contains(c);
    let fits = (1..=crate::limits::MAX_ERROR_CODE_BYTES).contains(&code.len());
    if fits && code.chars().all(token) && !HOST_CODES.contains(&code.as_str()) {
        code
    } else {
        INVALID_CODE.to_owned()
    }
}

impl From<ConnectorErrorKind> for v1::ErrorKind {
    fn from(kind: ConnectorErrorKind) -> Self {
        match kind {
            ConnectorErrorKind::Config => Self::Config,
            ConnectorErrorKind::Auth => Self::Auth,
            ConnectorErrorKind::Transient => Self::Transient,
            ConnectorErrorKind::RateLimited => Self::RateLimited,
            ConnectorErrorKind::Data => Self::Data,
            ConnectorErrorKind::Unsupported => Self::Unsupported,
            ConnectorErrorKind::Fenced => Self::Fenced,
            ConnectorErrorKind::Stopped => Self::Stopped,
            ConnectorErrorKind::Internal => Self::Internal,
        }
    }
}

/// The error kind `value` names; one this end does not know is internal.
fn kind(value: i32) -> ConnectorErrorKind {
    match v1::ErrorKind::try_from(value) {
        Ok(v1::ErrorKind::Config) => ConnectorErrorKind::Config,
        Ok(v1::ErrorKind::Auth) => ConnectorErrorKind::Auth,
        Ok(v1::ErrorKind::Transient) => ConnectorErrorKind::Transient,
        Ok(v1::ErrorKind::RateLimited) => ConnectorErrorKind::RateLimited,
        Ok(v1::ErrorKind::Data) => ConnectorErrorKind::Data,
        Ok(v1::ErrorKind::Unsupported) => ConnectorErrorKind::Unsupported,
        Ok(v1::ErrorKind::Fenced) => ConnectorErrorKind::Fenced,
        Ok(v1::ErrorKind::Stopped) => ConnectorErrorKind::Stopped,
        Ok(v1::ErrorKind::Internal | v1::ErrorKind::Unspecified) | Err(_) => {
            ConnectorErrorKind::Internal
        }
    }
}

impl From<&ConnectorError> for v1::Error {
    /// `error` as its host receives it: its causes, the first
    /// [`MAX_ERROR_CAUSES`](crate::limits::MAX_ERROR_CAUSES), each cut to
    /// [`SENT_CAUSE_BYTES`](crate::limits::SENT_CAUSE_BYTES), and its hint cut to
    /// [`SENT_HINT_BYTES`](crate::limits::SENT_HINT_BYTES).
    fn from(error: &ConnectorError) -> Self {
        let causes = error
            .causes()
            .map(|mut cause| {
                super::status::cut(&mut cause, crate::limits::SENT_CAUSE_BYTES);
                cause
            })
            .collect();
        let hint = error.hint().map(|hint| {
            let mut hint = hint.to_owned();
            super::status::cut(&mut hint, crate::limits::SENT_HINT_BYTES);
            hint
        });
        let within = |subject: &&str| {
            crate::limits::SENT_SUBJECT_BYTES >= nurt_wire::limits::count(subject.len())
        };
        let subject = error.subject().filter(within).map(ToOwned::to_owned);
        Self {
            kind: v1::ErrorKind::from(error.kind()) as i32,
            message: error.to_string(),
            code: error.code().map(ToOwned::to_owned),
            retry_after: error.retry_after().map(duration),
            limit: error.limit().map(|limit| v1::LimitExceeded {
                name: limit.name.to_owned(),
                limit: limit.limit,
                actual: limit.actual,
            }),
            causes,
            hint,
            subject,
        }
    }
}

impl ConnectorError {
    /// The error a connector sent as `error`, as its host keeps it: with its texts, its causes'
    /// among them, passed through `scrubbed` before they are shown and bounded, as
    /// [`received`](Self::received) keeps an error, and its subject where its message starts with
    /// it.
    ///
    /// # Errors
    ///
    /// [`Invalid`] for a wait no duration holds.
    pub fn from_wire(
        error: v1::Error,
        scrubbed: &dyn Fn(String) -> String,
    ) -> Result<Self, Invalid> {
        let limit = error.limit.and_then(|limit| {
            // A name no limit has, a connector's own among them, carries no limit across.
            let named = nurt_wire::Limit::named(&limit.name)?;
            Some(LimitExceeded {
                name: named.name(),
                limit: limit.limit,
                actual: limit.actual,
            })
        });
        let decoded = Self::new(kind(error.kind), error.message)
            .subject_at(error.subject.as_deref().unwrap_or_default())
            .with_retry_after(error.retry_after.map(std_duration).transpose()?)
            .with_limit(limit)
            .with_code(error.code.map(admitted))
            .with_hint(error.hint)
            .with_causes(error.causes);
        // Text a connector chose: scrubbed, then shown and bounded, where it is received.
        Ok(decoded.received(scrubbed))
    }
}
