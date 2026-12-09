//! Heavy values: in a world of them, a long string on two consecutive records of every
//! thirty-two a stream pushing Arrow sends, each longer than half the engine's frame, so a push
//! holding both passes the frame and the engine cuts it into pieces, each a push of its own; the
//! destination keeps a short form of each, which the model expects.

#[cfg(test)]
mod tests;

use std::ops::Range;

use crate::rng::SplitMix64;
use crate::workload::Row;

/// The column heavy values arrive in, which a stream pushing them declares as text.
pub(crate) const COLUMN: &str = "heavy";

/// Rows apart that begin a run of two carrying a heavy value.
const EVERY: i64 = 32;

/// Whether `row` carries a heavy value: two consecutive rows of every [`EVERY`].
pub(crate) fn carried(row: &Row) -> bool {
    row.offset.rem_euclid(EVERY) < 2
}

/// The offsets of the pieces the engine cuts a batch of `rows`, consecutive rows, into.
///
/// Each is the longest run of rows a frame admits: one heavy value at most, two passing the
/// frame, and every other row up to the next heavy value, the rest of a batch weighing far less
/// than the eighth of a frame one heavy value leaves. A batch of one heavy value or none is one
/// piece.
pub(crate) fn pieces(rows: &[Row]) -> Vec<Range<usize>> {
    let offset = |row: &Row| usize::try_from(row.offset).unwrap_or(usize::MAX);
    let (Some(first), Some(last)) = (rows.first(), rows.last()) else {
        return Vec::new();
    };
    let mut pieces = Vec::new();
    let (mut start, mut carrying) = (offset(first), false);
    for row in rows.iter().filter(|row| carried(row)) {
        if carrying {
            pieces.push(start..offset(row));
            start = offset(row);
        }
        carrying = true;
    }
    pieces.push(start..offset(last).saturating_add(1));
    pieces
}

/// Bytes of each heavy value of a world whose engine's frame is `frame` bytes, drawn from `rng`:
/// more than half of it, so a push of two passes it, and no more than seven eighths, so a row of
/// one fits a frame alone beside what the frame takes for itself and is never refused.
pub(crate) fn bytes(frame: u64, rng: &mut SplitMix64) -> usize {
    let least = frame / 2 + 1;
    let most = frame - frame / 8;
    usize::try_from(least + rng.below(most - least)).unwrap_or(usize::MAX)
}

/// The heavy value of `row`, `bytes` long: its length in decimal and a colon, then digits each
/// one more than the last, modulo ten, the first the last digit of `row`'s id; so a value cut
/// short or run on no longer says its length.
pub(crate) fn value(row: &Row, bytes: usize) -> String {
    let header = format!("{bytes}:");
    let digits = run(row.id.rem_euclid(10), bytes.saturating_sub(header.len()));
    format!("{header}{digits}")
}

/// `length` digits, each one more than the last, modulo ten, from `first`.
fn run(first: i64, length: usize) -> String {
    let cycle: String = (0..10)
        .map(|step| char::from(b'0' + u8::try_from((first + step) % 10).unwrap_or(0)))
        .collect();
    let mut digits = cycle.repeat(length / 10 + 1);
    digits.truncate(length);
    digits
}

/// The short form the destination keeps of a heavy value whose first digit is `first`.
pub(crate) fn condensed(first: i64) -> String {
    format!("{COLUMN}:{first}")
}

/// The short form of the stored text `text` where it is a heavy value, byte for byte, as long as
/// it says; `None` where it is anything else, which the destination keeps as it is.
pub(crate) fn condense(text: &str) -> Option<String> {
    let (length, digits) = text.split_once(':')?;
    if length.parse::<usize>().ok()? != text.len() {
        return None;
    }
    let first = digits.bytes().next()?.checked_sub(b'0')?;
    if first > 9 {
        return None;
    }
    let first = i64::from(first);
    (digits == run(first, digits.len())).then(|| condensed(first))
}

/// The short form the destination keeps of the heavy value `row` carries.
pub(crate) fn expected(row: &Row) -> String {
    condensed(row.id.rem_euclid(10))
}
