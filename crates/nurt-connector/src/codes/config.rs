//! The codes of what a connector was told to read or write and cannot find, reach or name.

use super::{By, Code};
use crate::ConnectorErrorKind as K;

/// The code of the `Config` error refusing a configuration that is not one of the connector's:
/// a field it does not have, or a value of the wrong kind, naming the field and never its value.
///
/// Its user mends the field the message names. [`parse_config`](crate::parse_config) gives it,
/// for every connector the SDK adapts.
pub const CONFIG_INVALID: &str = "config_invalid";

/// The code of the `Config` error naming a database, a server's namespace of schemas and tables,
/// that the connector was told to connect to and its server does not hold.
///
/// Its user names a database the server holds.
pub const DATABASE_MISSING: &str = "database_missing";

/// The code of the `Config` error naming a schema, a database's namespace of tables, that the
/// connector was told to read or write in and its system does not hold.
///
/// Its user names a schema the system holds, or creates it.
pub const SCHEMA_MISSING: &str = "schema_missing";

/// The code of the `Config` error naming a table the connector was told to read or write that
/// its system does not hold.
///
/// Its user names a table the system holds.
pub const TABLE_MISSING: &str = "table_missing";

/// The code of the error naming a column a table lacks: a `Config` error where the connector
/// was told of it, as the column a source reads in order of, and a `Data` error where rows were
/// written with it and the table a commit publishes them into lacks it.
///
/// Its user names a column the table has. Rows written with a column their table lacks are a
/// fault to report: the engine adds a column to a table before it writes one.
pub const COLUMN_MISSING: &str = "column_missing";

/// The code of the `Auth` error for what the connector's credentials may not do that it was
/// asked to, as reading a table, writing into a schema or making a table in it.
///
/// Its user grants the credentials what the hint says, as a `GRANT` ending `TO <role>`.
pub const PERMISSION_DENIED: &str = "permission_denied";

/// The code of the `Config` error refusing what a source would read as a stream, as a table,
/// whose name no [`StreamName`](crate::StreamName) takes: an empty or a too long one, or one
/// holding a character that acts on a terminal or reorders or hides the text around it.
///
/// A source refuses it, rather than leave it out or name its stream otherwise: left out, what
/// it was told or found to read would go unread unseen, and a name made up could be another
/// stream's. [`ConnectorError::stream_name_invalid`](crate::ConnectorError::stream_name_invalid)
/// makes the refusal, and its hint says how to rename it or leave it out. What would never be a
/// stream, as a hidden file is to a files source, is no stream whatever its name, and is not
/// refused.
pub const STREAM_NAME_INVALID: &str = "stream_name_invalid";

/// The code of the `Config` error refusing what a source would read as a partition, as a file
/// of a stream's directory, whose name no [`PartitionId`](crate::PartitionId) takes, as
/// [`STREAM_NAME_INVALID`] refuses a stream's:
/// [`ConnectorError::partition_id_invalid`](crate::ConnectorError::partition_id_invalid) makes
/// the refusal.
///
/// Its user renames what bore the name, or leaves it out of what the source reads.
pub const PARTITION_ID_INVALID: &str = "partition_id_invalid";

/// The codes of this part, as [`ALL`](super::ALL) lists them.
pub(super) const LISTED: &[Code] = &[
    Code::new(CONFIG_INVALID, &[K::Config], &[By::Config]),
    Code::new(DATABASE_MISSING, &[K::Config], &[By::Connector]),
    Code::new(SCHEMA_MISSING, &[K::Config], &[By::Connector]),
    Code::new(TABLE_MISSING, &[K::Config], &[By::Connector]),
    Code::new(
        COLUMN_MISSING,
        &[K::Config, K::Data],
        &[By::Connector, By::Sqlgen],
    ),
    Code::new(PERMISSION_DENIED, &[K::Auth], &[By::Connector]),
    Code::new(STREAM_NAME_INVALID, &[K::Config], &[By::Connector]),
    Code::new(PARTITION_ID_INVALID, &[K::Config], &[By::Connector]),
];
