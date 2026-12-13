//! What the merge refuses, each under a code that stays the same.
//!
//! A refusal is a condition whoever wrote the rows or changed the schema caused. It travels as
//! Arrow's error, which the merge's own failures are too, and [`failed`] gives it back as a
//! connector's error with its code.

use arrow_schema::ArrowError;

use crate::ConnectorError;
pub(crate) use crate::codes::{
    DELETION_UNTIMED, FLAG_ON_KEY, FLAG_ON_MISSING_COLUMN, FLAGS_INVALID, MERGE_KEY_INVALID,
    OP_INVALID, SEQUENCE_MISSING, TYPE_UNCONVERTIBLE, VALUE_UNHOLDABLE,
};

/// A refusal of the merge: its code and what was refused.
#[derive(Debug)]
struct Refused {
    code: &'static str,
    message: String,
    /// What Arrow refused, where the refusal is of an operation of Arrow's.
    cause: Option<ArrowError>,
}

impl std::fmt::Display for Refused {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for Refused {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.cause.as_ref().map(|cause| cause as _)
    }
}

/// The refusal coded `code` of what `message` says.
pub(crate) fn refused(code: &'static str, message: impl Into<String>) -> ArrowError {
    ArrowError::ExternalError(Box::new(Refused {
        code,
        message: message.into(),
        cause: None,
    }))
}

/// The refusal coded `code` of what `message` says, which `cause`, Arrow's error, explains.
pub(crate) fn caused(
    code: &'static str,
    message: impl Into<String>,
    cause: ArrowError,
) -> ArrowError {
    ArrowError::ExternalError(Box::new(Refused {
        code,
        message: message.into(),
        cause: Some(cause),
    }))
}

/// The code `error` was refused under; none where it is a failure of the merge itself.
pub(crate) fn code(error: &ArrowError) -> Option<&'static str> {
    match error {
        ArrowError::ExternalError(source) => {
            source.downcast_ref::<Refused>().map(|refused| refused.code)
        }
        _ => None,
    }
}

/// `error`, met while `doing`, as a connector's, which keeps it as its cause: a refusal is a
/// `Data` error under its code, and anything else a failure of the merge itself.
pub fn failed(doing: &str, error: ArrowError) -> ConnectorError {
    let message = format!("{doing}: {error}");
    match code(&error) {
        Some(code) => ConnectorError::data(message).with_code(code),
        None => ConnectorError::internal(message),
    }
    .with_source(error)
}
