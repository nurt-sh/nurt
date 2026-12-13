"""What the tests of streams read in phases and as changes share."""

from __future__ import annotations

from pathlib import Path

import nurt
from nurt.connector import Cursor, ReadStream


def host(tmp_path: Path, connectors: Path) -> nurt.Host:
    """A host of the reference connectors in `connectors`, writing in `tmp_path`."""
    return nurt.Host(connectors=connectors, allow_write=[tmp_path], trust_binaries=True)


def into_sqlite(tmp_path: Path) -> nurt.Connector:
    """The reference SQLite connector, writing `out.db` in `tmp_path`."""
    return nurt.Connector(
        "sh.nurt.sqlite",
        config={"path": str(tmp_path / "out.db")},
        access=nurt.Access(write=[tmp_path]),
    )


class Position(Cursor):
    """Where a read resumes: the next row's position."""

    next: int = 0


def cdc(name: str, source: ReadStream, tmp_path: Path) -> nurt.PipelineBuilder:
    """The pipeline `name`, reading `source`'s stream `rows` as changes, merged by `id`, once."""
    merged = nurt.stream("rows", read="cdc", write=nurt.merge("id"))
    return nurt.pipeline(
        name,
        source=source,
        destination=into_sqlite(tmp_path),
        streams=[merged],
        retry=nurt.Retry(max_attempts=1),
    )
