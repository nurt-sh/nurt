"""Write a connector in Python: its configuration, its reads or writes, the SDK's choreography."""

from __future__ import annotations

from nurt.connector import merge
from nurt.connector._capabilities import (
    Capabilities,
    DeleteModes,
    IdentifierRules,
    NestedSupport,
    SchemaChanges,
    WriteModes,
)
from nurt.connector._changes import (
    OP_COLUMN,
    SEQ_COLUMN,
    UNCHANGED_COLUMN,
    ChangeOp,
    changes,
)
from nurt.connector._commit import CommitKey, CommitMeta, Receipt, SegmentRange, SegmentSet
from nurt.connector._config import Config
from nurt.connector._context import (
    Exclusion,
    Headroom,
    Limits,
    Partition,
    PartitionPlan,
    PartitionState,
    StreamContext,
    StreamState,
    checkpoint,
)
from nurt.connector._cursor import Cursor
from nurt.connector._declared import ConnectContext
from nurt.connector._destination import DestinationConnector, OpenContext, Opened, destination
from nurt.connector._failures import (
    COLUMN_MISSING,
    COMMIT_STALE,
    CURSOR_UNISSUED,
    LIMIT_EXCEEDED,
    RETENTION_LOST,
    SCHEMA_CONFLICT,
    TABLE_OWNED,
    TEXT_UNSTORABLE,
    TYPE_UNSTORABLE,
    VALUE_OUT_OF_RANGE,
    VALUE_UNREPRESENTABLE,
    ConnectorError,
    Fenced,
    InvalidConfig,
    InvalidData,
    RateLimited,
    Transient,
    Unauthorized,
    Unsupported,
)
from nurt.connector._landed import Answer, Fence, answer
from nurt.connector._secret import Secret
from nurt.connector._serve import acknowledging_source_factory, readable_destination_factory, serve
from nurt.connector._session import Session, TableWriter, WriteStats
from nurt.connector._source import ReadStream, SourceConnector, source, stream
from nurt.connector._spec import Checkpointing, StreamSpec
from nurt.connector._tables import ChangeColumns, HistoryColumns, MergeKey, RootKey, to_arrow

__all__ = [
    "COLUMN_MISSING",
    "COMMIT_STALE",
    "CURSOR_UNISSUED",
    "LIMIT_EXCEEDED",
    "OP_COLUMN",
    "RETENTION_LOST",
    "SCHEMA_CONFLICT",
    "SEQ_COLUMN",
    "TABLE_OWNED",
    "TEXT_UNSTORABLE",
    "TYPE_UNSTORABLE",
    "UNCHANGED_COLUMN",
    "VALUE_OUT_OF_RANGE",
    "VALUE_UNREPRESENTABLE",
    "Answer",
    "Capabilities",
    "ChangeColumns",
    "ChangeOp",
    "Checkpointing",
    "CommitKey",
    "CommitMeta",
    "Config",
    "ConnectContext",
    "ConnectorError",
    "Cursor",
    "DeleteModes",
    "DestinationConnector",
    "Exclusion",
    "Fence",
    "Fenced",
    "Headroom",
    "HistoryColumns",
    "IdentifierRules",
    "InvalidConfig",
    "InvalidData",
    "Limits",
    "MergeKey",
    "NestedSupport",
    "OpenContext",
    "Opened",
    "Partition",
    "PartitionPlan",
    "PartitionState",
    "RateLimited",
    "ReadStream",
    "Receipt",
    "RootKey",
    "SchemaChanges",
    "Secret",
    "SegmentRange",
    "SegmentSet",
    "Session",
    "SourceConnector",
    "StreamContext",
    "StreamSpec",
    "StreamState",
    "TableWriter",
    "Transient",
    "Unauthorized",
    "Unsupported",
    "WriteModes",
    "WriteStats",
    "acknowledging_source_factory",
    "answer",
    "changes",
    "checkpoint",
    "destination",
    "merge",
    "readable_destination_factory",
    "serve",
    "source",
    "stream",
    "to_arrow",
]
