from collections.abc import Awaitable, Callable, Sequence
from datetime import timedelta
from os import PathLike
from typing import Protocol, final

import pyarrow as pa

__all__ = [
    "COLUMN_MISSING",
    "COMMIT_STALE",
    "CONFIG_INVALID",
    "CONNECTION_LOST",
    "CURSOR_INVALID",
    "CURSOR_UNISSUED",
    "DATABASE_MISSING",
    "DEADLOCK",
    "DISK_FULL",
    "HOST_CODES",
    "LIMIT_EXCEEDED",
    "LOCK_TIMEOUT",
    "LOGIN_FAILED",
    "LOGIN_METHOD_REFUSED",
    "OP_COLUMN",
    "OUT_OF_RESOURCES",
    "PARTITION_ID_INVALID",
    "PERMISSION_DENIED",
    "RETENTION_LOST",
    "SCHEMA_CONFLICT",
    "SCHEMA_MISSING",
    "SEQ_COLUMN",
    "SERIALIZATION_FAILED",
    "SERVER_ENCODING_UNSUPPORTED",
    "SERVER_READ_ONLY",
    "STATEMENT_STALE",
    "STATEMENT_TIMEOUT",
    "STREAM_NAME_INVALID",
    "TABLE_MISSING",
    "TABLE_OWNED",
    "TEXT_UNSTORABLE",
    "TLS_HANDSHAKE_FAILED",
    "TLS_UNAVAILABLE",
    "TLS_UNTRUSTED",
    "TOO_MANY_CONNECTIONS",
    "TRANSACTION_TIMEOUT",
    "TYPE_UNSTORABLE",
    "UNCHANGED_COLUMN",
    "VALUE_OUT_OF_RANGE",
    "VALUE_REFUSED",
    "VALUE_UNREPRESENTABLE",
    "Batch",
    "Changes",
    "Checkpoint",
    "DestinationFactory",
    "Events",
    "Host",
    "MergeError",
    "Notice",
    "Pipeline",
    "PipelineBuilder",
    "Run",
    "Schema",
    "SourceFactory",
    "StreamContext",
    "Transform",
    "__version__",
    "admitted",
    "answer",
    "certify_destination",
    "certify_source",
    "certify_transform",
    "clauses",
    "folded",
    "holds",
    "in_quotes",
    "merge_children_sparse",
    "merge_sparse",
    "minimal_capabilities",
    "read_back",
    "refuse_history_generation",
    "serve",
    "table_schema",
    "to_arrow",
    "tombstone_schema",
    "unreadable_capabilities",
    "written_schema",
]

__version__: str
HOST_CODES: tuple[str, ...]
COMMIT_STALE: str
TABLE_OWNED: str
SCHEMA_CONFLICT: str
COLUMN_MISSING: str
RETENTION_LOST: str
CURSOR_UNISSUED: str
LIMIT_EXCEEDED: str
TYPE_UNSTORABLE: str
TEXT_UNSTORABLE: str
VALUE_OUT_OF_RANGE: str
VALUE_UNREPRESENTABLE: str
SCHEMA_MISSING: str
TABLE_MISSING: str
PERMISSION_DENIED: str
STREAM_NAME_INVALID: str
PARTITION_ID_INVALID: str
CONFIG_INVALID: str
CURSOR_INVALID: str
DATABASE_MISSING: str
VALUE_REFUSED: str
CONNECTION_LOST: str
LOGIN_FAILED: str
LOGIN_METHOD_REFUSED: str
TLS_UNTRUSTED: str
TLS_UNAVAILABLE: str
TLS_HANDSHAKE_FAILED: str
TOO_MANY_CONNECTIONS: str
OUT_OF_RESOURCES: str
DISK_FULL: str
SERVER_ENCODING_UNSUPPORTED: str
SERVER_READ_ONLY: str
LOCK_TIMEOUT: str
STATEMENT_TIMEOUT: str
TRANSACTION_TIMEOUT: str
DEADLOCK: str
SERIALIZATION_FAILED: str
STATEMENT_STALE: str
OP_COLUMN: str
SEQ_COLUMN: str
UNCHANGED_COLUMN: str

class _StreamName(Protocol):
    @property
    def name(self) -> str: ...
    @property
    def namespace(self) -> str | None: ...

class _Tls(Protocol):
    @property
    def cert(self) -> str | PathLike[str]: ...
    @property
    def key(self) -> str | PathLike[str]: ...
    @property
    def ca(self) -> str | PathLike[str]: ...

class _HostSettings(Protocol):
    @property
    def connectors(self) -> Sequence[str | PathLike[str]]: ...
    @property
    def allow_write(self) -> Sequence[str | PathLike[str]]: ...
    @property
    def allow_read(self) -> Sequence[str | PathLike[str]]: ...
    @property
    def always_readable(self) -> Sequence[str | PathLike[str]]: ...
    @property
    def allow_network(self) -> bool: ...
    @property
    def build_wait(self) -> timedelta | None: ...
    @property
    def allow_env(self) -> Sequence[str]: ...
    @property
    def allow_secret_files(self) -> Sequence[str | PathLike[str]]: ...
    @property
    def _weak_secret_store(self) -> Callable[[str], str | None] | None: ...
    @property
    def remote(self) -> _Tls | None: ...
    @property
    def trust_binaries(self) -> bool: ...
    @property
    def _sources(self) -> Sequence[SourceFactory]: ...
    @property
    def _destinations(self) -> Sequence[DestinationFactory]: ...
    @property
    def _native_transforms(self) -> Sequence[tuple[str, Transform]]: ...

@final
class Host:
    def __new__(cls, settings: _HostSettings, origin: Host | None = None) -> Host: ...

@final
class PipelineBuilder:
    @staticmethod
    def parse(text: str) -> PipelineBuilder: ...
    @staticmethod
    def read(path: str | PathLike[str]) -> PipelineBuilder: ...
    def build(self, host: Host) -> Pipeline: ...
    def reset(self, host: Host, streams: Sequence[str | _StreamName], *, tables: bool) -> str: ...
    def reset_all(self, host: Host) -> str: ...

@final
class Pipeline:
    def document(self) -> str: ...
    def check(self) -> None: ...
    def discover(self) -> str: ...
    def start(self) -> Run: ...
    def run(self) -> tuple[str, str | None]: ...

@final
class Checkpoint:
    def __new__(cls, cursor: str, of: type) -> Checkpoint: ...

@final
class Changes:
    def __new__(cls, batch: object) -> Changes: ...

@final
class StreamContext:
    def checkpoint_due(self) -> bool: ...
    @property
    def partition(self) -> str: ...
    @property
    def unbounded(self) -> bool: ...
    @property
    def follows(self) -> bool: ...
    @property
    def resumes(self) -> bool: ...
    @property
    def excluded(self) -> list[str]: ...
    @property
    def limits(self) -> list[tuple[str, int]]: ...
    def stopped(self) -> bool: ...
    def notify(self, notice: Notice) -> None: ...

@final
class Notice:
    @staticmethod
    def replan() -> Notice: ...
    @staticmethod
    def behind(records: int, bytes: int | None, time: timedelta | None) -> Notice: ...

class _Stream(Protocol):
    @property
    def spec(self) -> str: ...
    def plan(
        self,
        phase: int | None,
        positions: Sequence[tuple[str, bool, str | None]],
        generation: int | None,
        completed: Sequence[int],
    ) -> tuple[int | None, Sequence[tuple[str, bool]], Sequence[tuple[str, str]]]: ...
    def committed(self, cursors: Sequence[tuple[str, str | None]]) -> None: ...
    def acknowledged(self, partition: str) -> str | None: ...
    def read(self, partition: str, cursor: str | None, context: StreamContext) -> object: ...

class _Connected(Protocol):
    @property
    def streams(self) -> Sequence[_Stream]: ...
    @property
    def discovers(self) -> bool: ...
    def check(self) -> None: ...

@final
class SourceFactory:
    def __new__(
        cls,
        id: str,
        version: str,
        config_schema: str,
        acknowledges: bool,
        connect: Callable[[str, str | None], _Connected],
    ) -> SourceFactory: ...
    @property
    def id(self) -> str: ...

class _Writer(Protocol):
    def write(self, segment: int, batch: object) -> None: ...
    def flush(self) -> tuple[int, int]: ...

class _Session(Protocol):
    def apply_schema(self, change: str) -> None: ...
    def writer(self, table: str) -> _Writer: ...
    def discard_staged(self) -> None: ...
    def commit(self, meta: str) -> str: ...
    def close(self) -> None: ...

class _ConnectedDestination(Protocol):
    def capabilities(self) -> str: ...
    def check(self) -> None: ...
    def open(self, pipeline: str) -> tuple[_Session, str]: ...
    def published(self, table: str) -> list[list[object]]: ...

@final
class DestinationFactory:
    def __new__(
        cls,
        id: str,
        version: str,
        config_schema: str,
        reads_back: bool,
        connect: Callable[[str, str | None], _ConnectedDestination],
    ) -> DestinationFactory: ...
    @property
    def id(self) -> str: ...

@final
class Transform:
    def __new__(
        cls,
        name: str,
        function: Callable[[pa.RecordBatch], object],
        filters: bool,
        output: pa.Schema | None,
        passes: Sequence[tuple[str, str]] | None = None,
    ) -> Transform: ...
    @property
    def name(self) -> str: ...

@final
class Events:
    def __iter__(self) -> Events: ...
    def __next__(self) -> str: ...
    def readable(self) -> Awaitable[bool]: ...
    def take(self) -> str | None: ...

@final
class Run:
    def events(self) -> Events: ...
    def status(self) -> str: ...
    def stop(self, mode: str) -> None: ...
    def wait(self) -> tuple[str, str | None]: ...
    def cancel(self) -> None: ...
    def detach(self, host: object) -> None: ...
    def wait_async(self) -> Awaitable[tuple[str, str | None]]: ...

def serve(
    args: Sequence[str],
    source: tuple[SourceFactory, bool] | None,
    destination: tuple[DestinationFactory, bool] | None,
) -> str | None: ...
def table_schema(capsule: object) -> str: ...
def clauses(role: str) -> list[tuple[str, str]]: ...
def certify_source(
    source: SourceFactory | tuple[str, str, _Tls],
    config: str,
    launcher: str | PathLike[str] | None = None,
    clause_memory: int | None = None,
) -> str: ...
def certify_destination(
    destination: DestinationFactory | tuple[str, str, _Tls],
    config: str,
    launcher: str | PathLike[str] | None = None,
) -> str: ...
def certify_transform(
    transform: Transform,
    inputs: Sequence[pa.RecordBatch],
    keys: Sequence[str],
    change_time: str | None = None,
) -> str: ...
def minimal_capabilities() -> str: ...
def answer(epoch: int, landed: str | None, key: str, after: str | None) -> str: ...
def in_quotes(text: str) -> str: ...
def unreadable_capabilities(answered: str) -> str | None: ...

@final
class Batch:
    def __arrow_c_array__(
        self, requested_schema: object | None = None
    ) -> tuple[object, object]: ...

@final
class Schema:
    def __arrow_c_schema__(self) -> object: ...

class MergeError(Exception): ...

def merge_sparse(
    schema_of: object,
    published: Sequence[object],
    buried: Sequence[object],
    incoming: Sequence[object],
    key: str,
) -> tuple[list[Batch], list[Batch]]: ...
def merge_children_sparse(
    schema_of: object,
    published: Sequence[object],
    incoming: Sequence[object],
    key: str,
    root: str,
    roots: Sequence[object],
) -> list[Batch]: ...
def read_back(schema_of: object, rows: Sequence[object]) -> list[Batch]: ...
def written_schema(stored: object, changes: str) -> Schema: ...
def admitted(exported: tuple[object, object], stored: object | None, key: str) -> None: ...
def holds(held: Sequence[object], schema_of: object) -> None: ...
def tombstone_schema(schema_of: object, key: str) -> Schema: ...
def folded(schema_of: object, held: Sequence[object], shapes: int, cells: int) -> list[Batch]: ...
def refuse_history_generation(table: str) -> None: ...
def to_arrow(table: str) -> Schema: ...
