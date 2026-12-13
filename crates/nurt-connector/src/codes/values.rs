//! The codes of the values, rows and columns a connector refuses, in the order
//! [`ConnectorError`](crate::ConnectorError) gives them: where more than one fits, the first wins.

use super::{By, Code};
use crate::ConnectorErrorKind as K;

/// The code of the error for a size or a count beyond a numeric limit, which always carries the
/// limit: a `Data` error made by [`ConnectorError::exceeds`](crate::ConnectorError::exceeds) for
/// a value or a row, and a `Config` one by
/// [`ConnectorError::config_exceeds`](crate::ConnectorError::config_exceeds) for a configured
/// value.
///
/// Its user lowers what passed the limit the message names: a row's largest values left out of
/// its stream, or a configured value made smaller.
pub const LIMIT_EXCEEDED: &str = nurt_wire::limits::LIMIT_EXCEEDED;

/// The code of the `Data` error refusing a batch's column whose Arrow type its table's column
/// does not hold when the batch is written, before any of its values is looked at.
///
/// Its user gives the column back the type its table holds, or loads it into another table.
pub const TYPE_UNSTORABLE: &str = "type_unstorable";

/// The code of the `Data` error refusing text that holds a character the destination's text
/// does not store, as a NUL, ahead of [`VALUE_UNREPRESENTABLE`].
///
/// Its user removes the character from the source's text.
pub const TEXT_UNSTORABLE: &str = "text_unstorable";

/// The code of the `Data` error refusing a value beyond the range its column holds: larger or
/// smaller than any it holds, of more integer digits, or a date or an instant outside its
/// calendar; one within that range is [`VALUE_UNREPRESENTABLE`] where it is refused.
///
/// Its user mends the value at its source, or leaves its stream out.
pub const VALUE_OUT_OF_RANGE: &str = "value_out_of_range";

/// The code of the `Data` error refusing a value within its column's range that the column
/// would hold only as another value, or not at all: one finer than it keeps, a float it would
/// change, or a special value its type has no place for, as an infinite date or a decimal's
/// `NaN`.
///
/// Its user reads or loads the column as a type that holds the value, as text.
pub const VALUE_UNREPRESENTABLE: &str = "value_unrepresentable";

/// The code of the `Data` error for a value a connector's server refused, or a constraint a row
/// broke, where the connector cannot tell which of the codes above it is: after them all.
///
/// Its user mends the value at its source, or the constraint it broke.
pub const VALUE_REFUSED: &str = "value_refused";

/// The codes of this part, as [`ALL`](super::ALL) lists them.
pub(super) const LISTED: &[Code] = &[
    Code::new(
        LIMIT_EXCEEDED,
        &[K::Data, K::Config],
        &[By::Connector, By::Source, By::Sqlgen, By::Serve],
    ),
    Code::new(TYPE_UNSTORABLE, &[K::Data], &[By::Connector]),
    Code::new(TEXT_UNSTORABLE, &[K::Data], &[By::Connector]),
    Code::new(VALUE_OUT_OF_RANGE, &[K::Data], &[By::Connector]),
    Code::new(VALUE_UNREPRESENTABLE, &[K::Data], &[By::Connector]),
    Code::new(VALUE_REFUSED, &[K::Data], &[By::Connector]),
];
