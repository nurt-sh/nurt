"""Connectors written with the SDK, placed in process."""

from __future__ import annotations

import gc
import importlib.metadata
import os
import sqlite3
import weakref
from collections.abc import Iterator
from pathlib import Path
from typing import cast

import pytest

import nurt
from nurt.connector import Config, ConnectContext, Cursor, _placed, source, stream
from nurt.connector import _source as declared
from nurt.connector._declared import package_version
from tests.connectors.tickets import Tickets
from tests.processes import children, ended


def into_sqlite(tmp_path: Path) -> nurt.Connector:
    return nurt.Connector(
        "sh.nurt.sqlite",
        config={"path": str(tmp_path / "out.db")},
        access=nurt.Access(write=[tmp_path]),
    )


def count(tmp_path: Path) -> int:
    with sqlite3.connect(tmp_path / "out.db") as database:
        return int(database.execute('SELECT count(*) FROM "tickets"').fetchone()[0])


def test_a_connector_runs_in_process_with_its_configuration(
    tmp_path: Path, connectors: Path
) -> None:
    host = nurt.Host(connectors=connectors, allow_write=[tmp_path], trust_binaries=True)
    local = nurt.local(Tickets, config={"pages": 5, "token": "t0ken"})
    nurt.pipeline("tickets", source=local, destination=into_sqlite(tmp_path)).build(host).run()
    assert count(tmp_path) == 50


def test_a_document_names_a_connector_the_host_registered(tmp_path: Path, connectors: Path) -> None:
    host = nurt.Host(connectors=connectors, allow_write=[tmp_path], trust_binaries=True).source(
        Tickets
    )
    document: dict[str, nurt.Json] = {
        "version": 1,
        "pipeline": "named",
        "source": {"connector": "io.example.tickets", "config": {"pages": 3, "token": "t0ken"}},
        "destination": {
            "connector": "sh.nurt.sqlite",
            "config": {"path": str(tmp_path / "out.db")},
            "access": {"write": [str(tmp_path)]},
        },
        "streams": [{"name": "tickets"}],
    }
    nurt.Pipeline.from_document(document).build(host).run()
    assert count(tmp_path) == 30


def test_a_refused_configuration_is_a_config_error_naming_no_value(
    tmp_path: Path, connectors: Path
) -> None:
    host = nurt.Host(connectors=connectors, allow_write=[tmp_path], trust_binaries=True)
    local = nurt.local(Tickets, config={"pages": "hunter2-pages", "token": "t0ken"})
    with pytest.raises(nurt.ConfigError) as raised:
        nurt.pipeline("refused", source=local, destination=into_sqlite(tmp_path)).build(host)
    assert "hunter2-pages" not in str(raised.value)
    assert "pages" in str(raised.value)


_PLANTED = "s3cr3t-t0ken-value"


def test_a_secret_in_a_source_exception_is_scrubbed(
    tmp_path: Path, connectors: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("NURT_TEST_TOKEN", _PLANTED)
    host = nurt.Host(
        connectors=connectors,
        allow_write=[tmp_path],
        allow_env=["NURT_TEST_TOKEN"],
        trust_binaries=True,
    )
    local = nurt.local(
        Tickets,
        config={"pages": 3, "token": "${env:NURT_TEST_TOKEN}", "fail_with_token": True},
    )
    built = nurt.pipeline(
        "scrubbed",
        source=local,
        destination=into_sqlite(tmp_path),
        retry=nurt.Retry(max_attempts=1),
    )
    with pytest.raises(nurt.SourceError) as raised:
        built.build(host).run()
    report = raised.value.report()
    for shown in (str(raised.value), report.message, *report.causes):
        assert _PLANTED not in shown
    assert os.environ["NURT_TEST_TOKEN"] == _PLANTED


def test_a_secret_in_a_failure_s_hint_is_scrubbed(
    tmp_path: Path, connectors: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("NURT_TEST_TOKEN", _PLANTED)
    host = nurt.Host(
        connectors=connectors,
        allow_write=[tmp_path],
        allow_env=["NURT_TEST_TOKEN"],
        trust_binaries=True,
    )
    local = nurt.local(
        Tickets,
        config={"pages": 3, "token": "${env:NURT_TEST_TOKEN}", "hint_with_token": True},
    )
    built = nurt.pipeline("hinted", source=local, destination=into_sqlite(tmp_path))
    with pytest.raises(nurt.SourceError) as raised:
        built.build(host).run()
    report = raised.value.report()
    assert report.connector_hint == "renew the token ***"
    for shown in (str(raised.value), report.message, *report.causes):
        assert _PLANTED not in shown


def test_a_class_without_check_is_refused_where_it_is_declared() -> None:
    with pytest.raises(TypeError, match="check"):

        @source(id="io.example.unchecked", config=Config)  # pyright: ignore[reportArgumentType, reportUntypedClassDecorator] - it has no check
        class Unchecked:
            def __init__(self, config: Config) -> None:
                del config


class _Since(Cursor):
    after: int = -1


class _PagesConfig(Config):
    pages: int


def test_a_stream_can_name_the_method_that_answers_its_partitions(
    tmp_path: Path, connectors: Path
) -> None:
    @source(id="io.example.parted", config=_PagesConfig, version="1.0.0")
    class Parted:
        def __init__(self, config: _PagesConfig) -> None:
            self.pages = config.pages

        def check(self) -> None:
            """Reads need nothing checked first."""

        def regions(self) -> list[str]:
            return ["eu", "us"]

        @stream(cursor=_Since, partitions="regions")
        def rows(self, since: _Since, ctx: nurt.connector.StreamContext) -> Iterator[object]:
            for page in range(since.after + 1, self.pages):
                yield [{"id": f"{ctx.partition.id}-{page}"}]

    host = nurt.Host(connectors=connectors, allow_write=[tmp_path], trust_binaries=True)
    placed = nurt.local(Parted, config={"pages": 2})
    nurt.pipeline("parted", source=placed, destination=into_sqlite(tmp_path)).build(host).run()
    with sqlite3.connect(tmp_path / "out.db") as database:
        ids = sorted(row[0] for row in database.execute('SELECT "id" FROM "rows"'))
    assert ids == ["eu-0", "eu-1", "us-0", "us-1"]


def test_partitions_without_a_ctx_are_refused_where_the_stream_is_declared() -> None:
    with pytest.raises(TypeError, match="partitions"):

        @stream(partitions=lambda _self: ["a"])
        def rows(self: object) -> Iterator[object]:
            del self
            yield {"id": 1}


class _Holder:
    """What an instance of `HeldTickets` keeps: the pipeline that placed it, once it is built."""

    pipeline: nurt.Pipeline | None = None


_HOLDERS: dict[str, _Holder] = {}


class _HeldConfig(Config):
    pages: int
    holder: str


@source(id="io.example.held", config=_HeldConfig, version="1.0.0")
class HeldTickets:
    """A source whose instance keeps the holder its configuration names.

    An author's instance may keep what reaches its own pipeline, as this one does.
    """

    def __init__(self, config: _HeldConfig) -> None:
        self.pages = config.pages
        self.holder = _HOLDERS.get(config.holder)

    def check(self) -> None:
        """Reads need nothing checked first."""

    @stream(primary_key=["id"])
    def rows(self) -> Iterator[object]:
        """One row a page."""
        yield from ({"id": page} for page in range(self.pages))


def test_a_connector_reaching_its_pipeline_is_collected_with_its_connector_processes(
    tmp_path: Path, connectors: Path
) -> None:
    gc.collect()
    before = children()
    holder = _HOLDERS.setdefault("local", _Holder())
    host = nurt.Host(connectors=connectors, allow_write=[tmp_path], trust_binaries=True)
    holder.pipeline = nurt.pipeline(
        "cycle",
        source=nurt.local(HeldTickets, config={"pages": 1, "holder": "local"}),
        destination=into_sqlite(tmp_path),
    ).build(host)
    holder.pipeline.run()
    spawned = children() - before
    del _HOLDERS["local"]
    collected = weakref.ref(holder)
    del holder, host
    gc.collect()
    assert (collected() is None, ended(spawned)) == (True, True)


def test_a_connector_a_host_registers_reaching_its_pipeline_is_collected(
    tmp_path: Path, connectors: Path
) -> None:
    gc.collect()
    before = children()
    holder = _HOLDERS.setdefault("registered", _Holder())
    host = nurt.Host(connectors=connectors, allow_write=[tmp_path], trust_binaries=True)
    document: dict[str, nurt.Json] = {
        "version": 1,
        "pipeline": "cycle",
        "source": {"connector": "io.example.held", "config": {"pages": 1, "holder": "registered"}},
        "destination": {
            "connector": "sh.nurt.sqlite",
            "config": {"path": str(tmp_path / "out.db")},
            "access": {"write": [str(tmp_path)]},
        },
        "streams": [{"name": "rows"}],
    }
    holder.pipeline = nurt.Pipeline.from_document(document).build(host.source(HeldTickets))
    holder.pipeline.run()
    spawned = children() - before
    del _HOLDERS["registered"]
    collected = weakref.ref(holder)
    del holder, host
    gc.collect()
    assert (collected() is None, ended(spawned)) == (True, True)


def test_a_built_pipeline_and_its_run_keep_its_connector(tmp_path: Path, connectors: Path) -> None:
    @source(id="io.example.kept", config=_PagesConfig, version="1.0.0")
    class Kept:
        def __init__(self, config: _PagesConfig) -> None:
            self.pages = config.pages

        def check(self) -> None:
            """Reads need nothing checked first."""

        @stream(primary_key=["id"])
        def rows(self) -> Iterator[object]:
            yield {"id": self.pages}

    host = nurt.Host(connectors=connectors, allow_write=[tmp_path], trust_binaries=True)
    built = nurt.pipeline(
        "kept", source=nurt.local(Kept, config={"pages": 1}), destination=into_sqlite(tmp_path)
    ).build(host)
    del host
    kept = weakref.ref(Kept)
    del Kept
    gc.collect()
    assert kept() is not None, "a built pipeline reads with its connector"
    run = built.start()
    del built
    gc.collect()
    assert kept() is not None, "a run in progress reads with its connector"
    run.wait()
    assert count_rows(tmp_path) == 1


def count_rows(tmp_path: Path) -> int:
    with sqlite3.connect(tmp_path / "out.db") as database:
        return int(database.execute('SELECT count(*) FROM "rows"').fetchone()[0])


_INLINE = "hunter2-written-inline"


def test_a_local_connector_never_shows_its_configuration(tmp_path: Path, connectors: Path) -> None:
    placed = nurt.local(Tickets, config={"pages": "many", "token": _INLINE})
    for shown in (repr(placed), str(placed), f"{[placed]}"):
        assert _INLINE not in shown
    assert isinstance(hash(placed), int)
    host = nurt.Host(connectors=connectors, allow_write=[tmp_path], trust_binaries=True)
    with pytest.raises(nurt.ConfigError) as raised:
        nurt.pipeline("shown", source=placed, destination=into_sqlite(tmp_path)).build(host)
    report = raised.value.report()
    for shown in (str(raised.value), repr(raised.value), report.message, *report.causes):
        assert _INLINE not in shown


def _tables(tmp_path: Path) -> set[str]:
    with sqlite3.connect(tmp_path / "out.db") as database:
        listed = database.execute("SELECT name FROM sqlite_master WHERE type = 'table'")
        return {str(row[0]) for row in listed}


def test_streams_narrows_what_a_local_connector_loads(tmp_path: Path, connectors: Path) -> None:
    @source(id="io.example.two", config=_PagesConfig, version="1.0.0")
    class Two:
        def __init__(self, config: _PagesConfig) -> None:
            self.pages = config.pages

        def check(self) -> None:
            """Reads need nothing checked first."""

        @stream(primary_key=["id"])
        def wanted(self) -> Iterator[object]:
            yield {"id": self.pages}

        @stream(primary_key=["id"])
        def unwanted(self) -> Iterator[object]:
            yield {"id": self.pages}

    built = nurt.pipeline(
        "narrowed",
        source=nurt.local(Two, config={"pages": 1}),
        destination=into_sqlite(tmp_path),
        streams=[nurt.stream("wanted")],
    )
    entries = cast("list[dict[str, nurt.Json]]", built.document()["streams"])
    assert [entry["name"] for entry in entries] == ["wanted"]
    host = nurt.Host(connectors=connectors, allow_write=[tmp_path], trust_binaries=True)
    built.build(host).run()
    tables = _tables(tmp_path)
    assert "wanted" in tables
    assert "unwanted" not in tables


def _twin() -> type:
    """A connector class under the id every twin has."""

    @source(id="io.example.twin", config=_PagesConfig, version="1.0.0")
    class Twin:
        def __init__(self, config: _PagesConfig) -> None:
            self.pages = config.pages

        def check(self) -> None:
            """Reads need nothing checked first."""

        @stream(primary_key=["id"])
        def rows(self) -> Iterator[object]:
            yield {"id": self.pages}

    return Twin


def test_two_classes_under_one_id_are_refused(tmp_path: Path, connectors: Path) -> None:
    first, second = _twin(), _twin()
    host = nurt.Host(connectors=connectors, allow_write=[tmp_path], trust_binaries=True).source(
        first
    )
    host.source(first)
    with pytest.raises(ValueError, match=r"io\.example\.twin"):
        host.source(second)
    pipeline = nurt.pipeline(
        "twins", source=nurt.local(second, config={"pages": 1}), destination=into_sqlite(tmp_path)
    )
    with pytest.raises(ValueError, match=r"io\.example\.twin"):
        pipeline.build(host)
    same = nurt.local(first, config={"pages": 1})
    nurt.pipeline("twin", source=same, destination=into_sqlite(tmp_path)).build(host).run()


class _Base:
    """Streams a connector class inherits, one calling a method of its own."""

    def __init__(self, config: _PagesConfig) -> None:
        self.pages = config.pages

    def check(self) -> None:
        """Reads need nothing checked first."""

    def page(self, name: str) -> list[dict[str, nurt.Json]]:
        return [{"id": n, "from": name} for n in range(self.pages)]

    @stream(primary_key=["id"])
    def inherited(self) -> Iterator[object]:
        yield self.page("inherited")


def test_a_subclass_reads_its_base_s_streams_and_a_stream_stays_a_method(
    tmp_path: Path, connectors: Path
) -> None:
    @source(id="io.example.derived", config=_PagesConfig, version="1.0.0")
    class Derived(_Base):
        @stream(primary_key=["id"])
        def own(self) -> Iterator[object]:
            yield from self.inherited()

    host = nurt.Host(connectors=connectors, allow_write=[tmp_path], trust_binaries=True)
    placed = nurt.local(Derived, config={"pages": 3})
    nurt.pipeline("derived", source=placed, destination=into_sqlite(tmp_path)).build(host).run()
    with sqlite3.connect(tmp_path / "out.db") as database:
        for table in ("inherited", "own"):
            landed = database.execute(f'SELECT count(*) FROM "{table}"').fetchone()
            assert landed == (3,), table


def test_a_subclass_s_plain_method_replaces_a_stream_of_the_same_name() -> None:
    @source(id="io.example.replaced", config=_PagesConfig, version="1.0.0")
    class Replaced(_Base):
        def inherited(self) -> Iterator[object]:
            yield from ()

    assert declared.declaration(Replaced).streams == ()


def test_a_connector_s_version_is_read_once_for_its_package(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    looked: list[int] = []
    distributions = importlib.metadata.packages_distributions

    def counted() -> object:
        looked.append(1)
        return distributions()

    monkeypatch.setattr(importlib.metadata, "packages_distributions", counted)
    package_version.cache_clear()

    @source(id="io.example.unversioned", config=_PagesConfig)
    class Unversioned:
        def __init__(self, config: _PagesConfig) -> None:
            del config

        def check(self) -> None:
            """Reads need nothing checked first."""

    _placed.placed(Unversioned)
    _placed.placed(Unversioned)
    assert len(looked) == 1


def test_a_class_whose_init_names_context_is_told_its_connect_context(
    tmp_path: Path, connectors: Path
) -> None:
    told: list[ConnectContext] = []

    @source(id="io.example.told", config=_PagesConfig, version="1.0.0")
    class Told:
        def __init__(self, config: _PagesConfig, context: ConnectContext) -> None:
            told.append(context)
            self.pages = config.pages

        def check(self) -> None:
            """Reads need nothing checked first."""

        @stream(primary_key=["id"])
        def rows(self) -> Iterator[object]:
            yield {"id": self.pages}

    host = nurt.Host(connectors=connectors, allow_write=[tmp_path], trust_binaries=True)
    placed = nurt.local(Told, config={"pages": 1})
    nurt.pipeline("told", source=placed, destination=into_sqlite(tmp_path)).build(host).run()
    assert told
    assert set(told) == {ConnectContext(host=None)}, "in process, no host is named"
