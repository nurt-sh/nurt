//! What the model expects of a row's wide values: the short forms the destination keeps of its fat
//! and heavy values.

use nurt_connector::LogicalType;
use nurt_testkit::drawn::Scalar;

use super::{Pending, Sent};
use crate::workload::{Row, SimStream};
use crate::{fat, heavy};

/// Records the short form of the fat or heavy value `row` carries, where its column lands, in
/// `pending`.
pub(super) fn values(stream: &SimStream, row: &Row, pending: &mut Pending) {
    if stream.fat > 0 && fat::carried(row) && stream.lands(fat::COLUMN) {
        let wide = Sent::Json(fat::expected(row, stream.fat));
        pending.column(&[fat::COLUMN.into()], wide);
    }
    if stream.heavy && heavy::carried(row) && stream.lands(heavy::COLUMN) {
        let short = Scalar::Utf8(heavy::expected(row));
        pending.column(
            &[heavy::COLUMN.into()],
            Sent::Typed(short, LogicalType::Utf8),
        );
    }
}
