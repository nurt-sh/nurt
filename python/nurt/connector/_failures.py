"""What a connector raises to say what kind of failure it met; the host reports that kind.

These are a connector's own failures, apart from the `nurt.*Error` exceptions a run raises. Each
class is one of the Rust SDK's `ConnectorErrorKind`s, named as a Python exception is:
`ConnectorError` itself is `Internal`, `InvalidConfig` is `Config`, `Unauthorized` is `Auth` and
`InvalidData` is `Data`; `Transient`, `RateLimited`, `Unsupported` and `Fenced` keep their names.
"""

from __future__ import annotations

import copy
import re
from typing import ClassVar, Self, TypeVar, cast

from nurt import _native

COMMIT_STALE = _native.COMMIT_STALE
"""The code of `Fenced` where a commit expects another commit landed than the one that did."""
TABLE_OWNED = _native.TABLE_OWNED
"""The code of `InvalidConfig` where a table another pipeline created is changed or written."""
SCHEMA_CONFLICT = _native.SCHEMA_CONFLICT
"""The code of `InvalidData` where a schema change conflicts with what its table holds."""
SCHEMA_MISSING = _native.SCHEMA_MISSING
"""The code of `InvalidConfig` naming a schema the connector was told of that its system lacks."""
TABLE_MISSING = _native.TABLE_MISSING
"""The code of `InvalidConfig` naming a table the connector was told of that its system lacks."""
COLUMN_MISSING = _native.COLUMN_MISSING
"""The code of the failure naming a column its table lacks.

It is `InvalidConfig` where the connector was told of the column, and `InvalidData` where a
commit's table lacks a column its rows were written with.
"""
PERMISSION_DENIED = _native.PERMISSION_DENIED
"""The code of `Unauthorized` for what the connector was asked that its credentials may not do."""
STREAM_NAME_INVALID = _native.STREAM_NAME_INVALID
"""The code of `InvalidConfig` refusing what a source would read as a stream, as a table, by name.

A source refuses one whose name no stream takes, as one holding a character that reorders text,
rather than leave it out or name it otherwise, as Rust's `ConnectorError::stream_name_invalid`
does.
"""
PARTITION_ID_INVALID = _native.PARTITION_ID_INVALID
"""The code of `InvalidConfig` refusing what a source would read as a partition, by its name.

A plan's partition whose name no partition id takes is refused so, as Rust's
`ConnectorError::partition_id_invalid` refuses one.
"""
RETENTION_LOST = _native.RETENTION_LOST
"""The code of the failure where a source's retention dropped where a read would resume."""
CURSOR_UNISSUED = _native.CURSOR_UNISSUED
"""The code of the failure where a read is asked to start from a cursor it cannot have issued."""
LIMIT_EXCEEDED = _native.LIMIT_EXCEEDED
"""The code of `InvalidData` refusing a size or a count beyond a numeric limit, as a row's bytes."""
TYPE_UNSTORABLE = _native.TYPE_UNSTORABLE
"""The code of `InvalidData` refusing a column of an Arrow type its table's column does not hold."""
TEXT_UNSTORABLE = _native.TEXT_UNSTORABLE
"""The code of `InvalidData` refusing text that holds a character the destination's text cannot."""
VALUE_OUT_OF_RANGE = _native.VALUE_OUT_OF_RANGE
"""The code of `InvalidData` refusing a value beyond the range its column holds."""
VALUE_UNREPRESENTABLE = _native.VALUE_UNREPRESENTABLE
"""The code of `InvalidData` refusing a value its column would hold only as another, or not at all.

Where more than one of the codes of refused values fits, the first of `LIMIT_EXCEEDED`,
`TYPE_UNSTORABLE`, `TEXT_UNSTORABLE`, `VALUE_OUT_OF_RANGE` and this one wins, as in Rust.
"""

# A connection's codes and the configuration's, as Rust's `nurt_connector::codes` names them: a
# connector classifies its system's failure as one of these, of the kind each docstring says.
CONFIG_INVALID = _native.CONFIG_INVALID
"""The code of `InvalidConfig` refusing a configuration, naming the field and never its value."""
CURSOR_INVALID = _native.CURSOR_INVALID
"""The code of `InvalidData` for a stored cursor its stream cannot resume from."""
DATABASE_MISSING = _native.DATABASE_MISSING
"""The code of `InvalidConfig` naming a database the connector was told of that its server lacks."""
VALUE_REFUSED = _native.VALUE_REFUSED
"""The code of `InvalidData` for a value its server refused, where no code above tells which."""
CONNECTION_LOST = _native.CONNECTION_LOST
"""The code of `Transient` for a connection lost, never made within its timeout, or ended."""
LOGIN_FAILED = _native.LOGIN_FAILED
"""The code of `Unauthorized` for a login its server refused."""
LOGIN_METHOD_REFUSED = _native.LOGIN_METHOD_REFUSED
"""The code of `Unauthorized` where a server asks for a login the configuration does not allow."""
TLS_UNTRUSTED = _native.TLS_UNTRUSTED
"""The code of `InvalidConfig` for a server whose certificate does not verify."""
TLS_UNAVAILABLE = _native.TLS_UNAVAILABLE
"""The code of `InvalidConfig` for a server that offers no TLS where it is required."""
TLS_HANDSHAKE_FAILED = _native.TLS_HANDSHAKE_FAILED
"""The code of `InvalidConfig` for a TLS handshake failed other than by the certificate."""
TOO_MANY_CONNECTIONS = _native.TOO_MANY_CONNECTIONS
"""The code of `Transient`, or `RateLimited`, for a server at its limit of connections."""
OUT_OF_RESOURCES = _native.OUT_OF_RESOURCES
"""The code of `Transient` for a server out of memory or another resource it limits."""
DISK_FULL = _native.DISK_FULL
"""The code of `Transient` for a server whose disk is full."""
SERVER_ENCODING_UNSUPPORTED = _native.SERVER_ENCODING_UNSUPPORTED
"""The code of `InvalidConfig` for a database that stores text in an encoding not read."""
SERVER_READ_ONLY = _native.SERVER_READ_ONLY
"""The code of `Transient` for a server that takes no write, as a standby until promoted."""
LOCK_TIMEOUT = _native.LOCK_TIMEOUT
"""The code of `Transient` for a statement that waited for a lock past its timeout."""
STATEMENT_TIMEOUT = _native.STATEMENT_TIMEOUT
"""The code of `Transient` for a statement that ran past its timeout, or was cancelled."""
TRANSACTION_TIMEOUT = _native.TRANSACTION_TIMEOUT
"""The code of `Transient` for a transaction that ran past its server's timeout."""
DEADLOCK = _native.DEADLOCK
"""The code of `Transient` for a transaction its server aborted to break a deadlock."""
SERIALIZATION_FAILED = _native.SERIALIZATION_FAILED
"""The code of `Transient` for a transaction aborted so that another could go on."""
STATEMENT_STALE = _native.STATEMENT_STALE
"""The code of `Transient` for a statement kept prepared that no longer fits its table."""


def in_quotes(text: object) -> str:
    """`text`, as `str()` says it, in double quotes as a reader may be shown it, naming it alone.

    It is the Rust SDK's `in_quotes`: what would close the quotes, start an escape or deceive a
    reader is written as an escape that names it, and a text beyond the budget a message gives a
    value is cut within its quotes. A failure's message names a column, a table or the key of a
    row it refuses with it: `InvalidData(f"column {in_quotes(name)} holds a NUL")`.
    """
    return _native.in_quotes(str(text))


_CODE = re.compile(r"[a-z0-9_.-]+")
"""What a code may hold, as the protocol admits it: lower-case letters, digits, `_`, `.`, `-`."""


_Kind = TypeVar("_Kind", bound="ConnectorError")
"""A class of failure, as `ConnectorError.with_kind` makes one."""


class ConnectorError(Exception):
    """A connector's failure of a declared kind, and the machine code the host keeps beside it.

    `code` is lower-case letters, digits, `_`, `.` and `-`, as `http_429`, and none of the codes the
    host keeps for its own findings, such as `transport`. By default it is the class's name in
    snake case, `transient` for `Transient`, qualified by its module where that name is one of the
    host's: `tickets.deadline_exceeded` for `tickets.DeadlineExceeded`.

    `hint` says how its user may mend it, as `list fewer schemas`, apart from the message, as Rust's
    `with_hint`: the host keeps it as it keeps the message, and the error report gives it as
    `connector_hint`, the connector's words. It is text; one of nothing but whitespace is none. A
    hint that gives a statement to run names what its user may see as its system's syntax quotes a
    name, and leaves what must never be shown, as a role's name, as a placeholder in angle
    brackets: `GRANT USAGE ON SCHEMA "sales" TO <role>`.
    """

    kind: ClassVar[str] = "internal"
    subject: str | None = None
    """What the failure is about, where `with_subject` named it: the start of its message."""

    def __init__(self, message: str, *, code: str | None = None, hint: str | None = None) -> None:
        if code is not None and _CODE.fullmatch(code) is None:
            refused = f"a code is lower-case letters, digits, `_`, `.` and `-`, not {code!r}"
            raise ValueError(refused)
        if code in _native.HOST_CODES:
            refused = f"{code!r} is a code the host keeps for its own findings"
            raise ValueError(refused)
        # A caller that is not type-checked may pass anything.
        if hint is not None and not isinstance(cast("object", hint), str):
            refused = f"a hint is text, not {type(hint).__name__}"
            raise TypeError(refused)
        super().__init__(message)
        self.code = code
        self.hint = hint if hint is not None and hint.strip() else None

    def context(self, subject: object) -> Self:
        """This failure with `subject` named before its message, `table orders: ...`.

        It is of its class, with its code, its hint and, for `RateLimited`, its wait, as Rust's
        `ConnectorError::context` keeps them: `raise error.context(f"table {name}") from error`.
        """
        named = copy.copy(self)
        said = str(self)
        if self.subject is None:
            named.args = (f"{subject}: {said}",)
        else:
            # The subject stays first, as Rust's keeps it.
            named.args = (f"{self.subject}: {subject}{said[len(self.subject) :]}",)
        return named

    def with_subject(self, subject: object) -> Self:
        """This failure about `subject`, as `table orders`, named first, as Rust's `with_subject`.

        A failure is about one subject, and shows it once: one that names a subject keeps it, so
        each layer may name the table it works on; where it arose within it is its `context`. An
        empty subject is none.
        """
        named = str(subject)
        if self.subject is not None or not named:
            return self
        about = copy.copy(self)
        about.subject = named
        about.args = (f"{named}: {self}",)
        return about

    def without_hint(self) -> Self:
        """This failure with no hint, of its class, with its code and wait: Rust's `without_hint`.

        A hint that no longer says how to mend it, as once it is made a kind a retry mends, goes.
        """
        cleared = copy.copy(self)
        cleared.hint = None
        return cleared

    def with_kind(self, kind: type[_Kind]) -> _Kind:
        """This failure as one of `kind`, a class of these, with its message, code, hint and wait.

        It keeps them as Rust's `ConnectorError::with_kind` does, so a failure classified where it
        was met is made another kind where more is known, never written into a new one's message:
        `raise error.context("a statement kept prepared").with_kind(Transient) from error`. A code
        it was given stays; one it was not given follows its new class's name, as `code` says.

        `kind` is `ConnectorError` or one of its subclasses, and anything else a `TypeError`. Its
        `__init__` is not run: the failure keeps what it holds, and gains nothing a subclass's
        `__init__` would set.
        """
        # A caller that is not type-checked may pass anything.
        given = cast("object", kind)
        if not (isinstance(given, type) and issubclass(given, ConnectorError)):
            named = given.__name__ if isinstance(given, type) else f"a {type(given).__name__}"
            refused = f"a failure's kind is a class of nurt.connector's failures, not {named}"
            raise TypeError(refused)
        made = kind.__new__(kind, *self.args)
        made.__dict__.update(self.__dict__)
        return made


class Transient(ConnectorError):
    """A failure a retry may mend, `ConnectorErrorKind::Transient`: the engine tries again later."""

    kind = "transient"


class RateLimited(ConnectorError):
    """The remote system asked to slow down, `ConnectorErrorKind::RateLimited`.

    `retry_after` is the seconds before a retry, where it said, as Rust's `retry_after()`.
    """

    kind = "rate_limited"
    retry_after: float | None = None

    def __init__(
        self,
        message: str,
        *,
        retry_after: float | None = None,
        code: str | None = None,
        hint: str | None = None,
    ) -> None:
        super().__init__(message, code=code, hint=hint)
        self.retry_after = retry_after

    def with_retry_after(self, seconds: float | None) -> Self:
        """This failure asking a wait of `seconds` before a retry, as Rust's `with_retry_after`.

        A failure made `RateLimited` where it was met, `error.with_kind(RateLimited)`, says the
        wait so. It keeps its message, code and hint; `None` is no wait, and it keeps its own.
        """
        waiting = copy.copy(self)
        if seconds is not None:
            waiting.retry_after = seconds
        return waiting


class InvalidConfig(ConnectorError):
    """The configuration is invalid or names what does not exist, `ConnectorErrorKind::Config`."""

    kind = "config"


class Unauthorized(ConnectorError):
    """Credentials are missing, wrong, or lack a permission, `ConnectorErrorKind::Auth`.

    It is mended by what the credentials are granted, not by the configuration: a policy that shows
    them less than the whole of what they read, as row-level security binding a role does, is such
    a lack, coded `PERMISSION_DENIED`, as in Rust.
    """

    kind = "auth"


class InvalidData(ConnectorError):
    """A value or a batch is malformed, `ConnectorErrorKind::Data`."""

    kind = "data"


class Unsupported(ConnectorError):
    """The request needs what the connector cannot do, `ConnectorErrorKind::Unsupported`."""

    kind = "unsupported"


class Fenced(ConnectorError):
    """A newer session holds the destination, so this one may not commit: `Fenced` in Rust too.

    It is coded `commit_stale` where the commit expects another commit landed.
    """

    kind = "fenced"
