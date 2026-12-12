//! The codes of a destination's tables and commits, and of the rows it merges by key.

use super::{By, Code};
use crate::ConnectorErrorKind as K;

/// The code of the `Config` error a destination answers a pipeline with where it refers to a
/// table another pipeline created, which only that pipeline writes:
/// [`ConnectorError::table_owned`](crate::ConnectorError::table_owned) makes it.
///
/// Its user loads the stream into a table of another name.
pub const TABLE_OWNED: &str = "table_owned";

/// The code of the `Config` error for a table a pipeline would change that belongs to no
/// pipeline: one its database holds under the name that no pipeline created, or one whose
/// staging is gone.
///
/// Its user loads into a table of another name, or drops the table that holds the name; where
/// the staging was dropped, a new run makes it again.
pub const TABLE_UNOWNED: &str = "table_unowned";

/// The code of the `Config` error refusing a name the destination keeps for itself, as a table's
/// or as one read back.
///
/// Its user names another table.
pub const TABLE_NAME_RESERVED: &str = "table_name_reserved";

/// The code of the `Config` error for a table whose name the database takes for another, or for
/// two tables that would share the tables derived from their names, cut to the destination's
/// longest identifier.
///
/// Its user renames or moves the table that takes the name, or gives the streams names that
/// differ within that length.
pub const TABLE_NAME_CLASH: &str = "table_name_clash";

/// The code of the `Config` error refusing a column named as one the destination keeps beside a
/// table's own.
///
/// Its user renames the column, or leaves it out of the stream.
pub const COLUMN_NAME_RESERVED: &str = "column_name_reserved";

/// The code of the `Data` error a destination refuses a schema change with where its table
/// already holds what the change would make otherwise, such as a column of another type,
/// changing nothing: the engine resolves the change again around it.
///
/// Nothing is for its user to mend.
pub const SCHEMA_CONFLICT: &str = "schema_conflict";

/// The code of the `Data` error a merge's commit fails with where its table holds a column its
/// staging lacks, as one added outside the pipeline, which the merge would empty: the commit
/// publishes nothing.
///
/// Its user drops the column added outside the pipeline, or loads into another table.
pub const COLUMN_UNSTAGED: &str = "column_unstaged";

/// The code of the `Fenced` error a commit fails with where it expects another commit landed
/// than the last that did, as a copy a later commit overtook does: it publishes nothing.
///
/// Nothing is for its user to mend.
pub const COMMIT_STALE: &str = "commit_stale";

/// The code of the `Unsupported` error a destination that cannot read back what it published
/// refuses to with, as certification asks of one.
///
/// Certification marks what needs it inapplicable; nothing is for its user to mend.
pub const PUBLISHED: &str = "published";

/// The code of the `Data` error for a table merged by a key that names no column, or one its
/// table or its rows lack.
///
/// It is a fault to report: the engine checks a stream's key before it writes.
pub const MERGE_KEY_INVALID: &str = "merge_key_invalid";

/// The code of the `Data` error for a row, other than a truncate, that a table merges by key
/// and that lacks one of the key's columns.
///
/// It is the source's fault, which its user reports.
pub const MERGE_KEY_MISSING: &str = "merge_key_missing";

/// The code of the `Data` error for a row, other than a truncate, that a table merges by key
/// and that holds a null in one of the key's columns.
///
/// Its user fills the key's nulls at the source, or merges by another key.
pub const MERGE_KEY_NULL: &str = "merge_key_null";

/// The code of the `Data` error for a change that names no op, or none a change stream has.
///
/// It is the source's fault, which its user reports.
pub const OP_INVALID: &str = "op_invalid";

/// The code of the `Data` error for a row a table merges by key that has no sequence.
///
/// It is the source's fault, which its user reports.
pub const SEQUENCE_MISSING: &str = "sequence_missing";

/// The code of the `Data` error for a delete or a truncate of a history table whose deletes are
/// soft that says no deletion time.
///
/// It is the source's fault, which its user reports.
pub const DELETION_UNTIMED: &str = "deletion_untimed";

/// The code of the `Data` error for a change's unchanged flags that are no bitmap of bytes.
///
/// It is the source's fault, which its user reports.
pub const FLAGS_INVALID: &str = "flags_invalid";

/// The code of the `Data` error for a change that flags its key or its sequence, which every
/// change sets, unchanged.
///
/// It is the source's fault, which its user reports.
pub const FLAG_ON_KEY: &str = "flag_on_key";

/// The code of the `Data` error for a change that flags a field unchanged that is no column of
/// its table.
///
/// It is the source's fault, which its user reports.
pub const FLAG_ON_MISSING_COLUMN: &str = "flag_on_missing_column";

/// The code of the `Data` error for a column whose type converts to its table's by no
/// conversion that keeps every value.
///
/// Its user gives the column back the type its table holds, or loads it into another table.
pub const TYPE_UNCONVERTIBLE: &str = "type_unconvertible";

/// The code of the `Data` error for a value that does not fit the wider type its column took.
///
/// Its user mends the value at its source, or loads the column into another table.
pub const VALUE_UNHOLDABLE: &str = "value_unholdable";

/// The codes of this part, as [`ALL`](super::ALL) lists them.
pub(super) const LISTED: &[Code] = &[
    Code::new(TABLE_OWNED, &[K::Config], &[By::Connector, By::Sqlgen]),
    Code::new(TABLE_UNOWNED, &[K::Config], &[By::Sqlgen]),
    Code::new(TABLE_NAME_RESERVED, &[K::Config], &[By::Sqlgen]),
    Code::new(TABLE_NAME_CLASH, &[K::Config], &[By::Sqlgen]),
    Code::new(COLUMN_NAME_RESERVED, &[K::Config], &[By::Sqlgen]),
    Code::new(SCHEMA_CONFLICT, &[K::Data], &[By::Connector, By::Sqlgen]),
    Code::new(COLUMN_UNSTAGED, &[K::Data], &[By::Sqlgen]),
    Code::new(COMMIT_STALE, &[K::Fenced], &[By::Fence]),
    Code::new(PUBLISHED, &[K::Unsupported], &[By::Certify]),
    Code::new(MERGE_KEY_INVALID, &[K::Data], &[By::Sqlgen, By::Merge]),
    Code::new(MERGE_KEY_MISSING, &[K::Data], &[By::Sqlgen]),
    Code::new(MERGE_KEY_NULL, &[K::Data], &[By::Sqlgen]),
    Code::new(OP_INVALID, &[K::Data], &[By::Sqlgen, By::Merge]),
    Code::new(SEQUENCE_MISSING, &[K::Data], &[By::Sqlgen, By::Merge]),
    Code::new(DELETION_UNTIMED, &[K::Data], &[By::Sqlgen, By::Merge]),
    Code::new(FLAGS_INVALID, &[K::Data], &[By::Sqlgen, By::Merge]),
    Code::new(FLAG_ON_KEY, &[K::Data], &[By::Sqlgen, By::Merge]),
    Code::new(FLAG_ON_MISSING_COLUMN, &[K::Data], &[By::Sqlgen, By::Merge]),
    Code::new(TYPE_UNCONVERTIBLE, &[K::Data], &[By::Merge]),
    Code::new(VALUE_UNHOLDABLE, &[K::Data], &[By::Merge]),
];
