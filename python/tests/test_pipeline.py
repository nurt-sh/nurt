"""A pipeline built in code is the document it prints, and fails as that document would."""

from __future__ import annotations

import subprocess
import sys
import textwrap
from datetime import timedelta
from pathlib import Path

import pytest

import nurt
from nurt import Json
from tests.documents import generated


def built_in_code(tmp_path: Path) -> nurt.PipelineBuilder:
    database = tmp_path / "out.db"
    return nurt.pipeline(
        "coded",
        source=nurt.Connector(
            "sh.nurt.generator",
            config={"seed": 7, "streams": [{"name": "rows", "rows": 10}]},
        ),
        destination=nurt.Connector(
            "sh.nurt.sqlite",
            config={"path": str(database)},
            access=nurt.Access(write=[tmp_path]),
        ),
        streams=[nurt.stream("rows", write=nurt.append())],
        commit=nurt.Commit(every=timedelta(seconds=10), rows=1_000, size="64MiB"),
        resources=nurt.Resources(memory="64MiB", writers=2, partitions=4),
        retry=nurt.Retry(max_attempts=3, initial=timedelta(milliseconds=100)),
    )


def test_a_builder_is_the_document_it_prints(tmp_path: Path) -> None:
    document = built_in_code(tmp_path).document()
    assert document["pipeline"] == "coded"
    assert document["streams"] == [{"name": "rows", "write": "append"}]
    assert document["commit"] == {"every": "10s", "rows": 1000, "bytes": "64MiB"}
    assert document["resources"] == {"memory": "64MiB", "writers": 2, "partitions": 4}
    assert document["retry"] == {"max_attempts": 3, "initial": "100ms"}
    assert document["destination"] == {
        "connector": "sh.nurt.sqlite",
        "config": {"path": str(tmp_path / "out.db")},
        "access": {"write": [str(tmp_path)]},
    }


def test_a_builder_reaches_every_field_of_a_stream_and_of_the_document() -> None:
    document = nurt.pipeline(
        "everything",
        source=nurt.Connector("sh.nurt.generator", version="^1.2", digest="abc"),
        destination=nurt.Connector("sh.nurt.sqlite", endpoint="grpcs://db.example:7443"),
        streams=[
            nurt.stream(
                "t",
                read="incremental",
                write="append",
                deletes="soft",
                on_truncate="ignore",
                on_retention_loss="reset",
                schema=nurt.SchemaRules(policy="freeze", on_unsupported="refuse"),
                nested={"normalize": {"max_depth": 2}},
                columns={"email": nurt.Column(policy="discard_value", hint="utf8")},
                include=["email"],
                exclude=["x"],
                transform=[{"sql": "SELECT * FROM input"}],
            )
        ],
        defaults=nurt.Defaults(read=nurt.ReadMode.FULL, write=nurt.merge("id"), nested="json"),
        until="forever",
    ).document()
    assert document["source"] == {
        "connector": {"id": "sh.nurt.generator", "version": "^1.2", "digest": "abc"}
    }
    assert document["destination"] == {
        "connector": {"id": "sh.nurt.sqlite", "endpoint": "grpcs://db.example:7443"}
    }
    assert document["streams"] == [
        {
            "name": "t",
            "read": "incremental",
            "write": "append",
            "deletes": "soft",
            "on_truncate": "ignore",
            "on_retention_loss": "reset",
            "schema": {"policy": "freeze", "on_unsupported": "refuse"},
            "nested": {"normalize": {"max_depth": 2}},
            "columns": {"email": {"policy": "discard_value", "hint": "utf8"}},
            "include": ["email"],
            "exclude": ["x"],
            "transform": [{"sql": "SELECT * FROM input"}],
        }
    ]
    assert document["defaults"] == {
        "read": "full",
        "write": {"merge": {"key": ["id"]}},
        "nested": "json",
    }
    assert document["until"] == "forever"


def test_until_takes_a_duration() -> None:
    document = nurt.pipeline(
        "bounded",
        source=nurt.Connector("sh.nurt.generator"),
        destination=nurt.Connector("sh.nurt.sqlite"),
        until=timedelta(minutes=10),
    ).document()
    assert document["until"] == "600s"


def test_a_merge_and_a_history_name_their_key_and_need_one() -> None:
    merged = nurt.pipeline(
        "merged",
        source=nurt.Connector("sh.nurt.generator"),
        destination=nurt.Connector("sh.nurt.sqlite"),
        streams=[
            nurt.stream("t", write=nurt.merge("id", "region")),
            nurt.stream("u", write=nurt.history("id")),
        ],
    )
    assert merged.document()["streams"] == [
        {"name": "t", "write": {"merge": {"key": ["id", "region"]}}},
        {"name": "u", "write": {"history": {"key": ["id"]}}},
    ]
    with pytest.raises(ValueError, match="key"):
        nurt.merge()
    with pytest.raises(ValueError, match="key"):
        nurt.history()


def test_a_built_pipeline_discovers_its_source_s_streams(tmp_path: Path, connectors: Path) -> None:
    host = nurt.Host(connectors=connectors, allow_write=[tmp_path], trust_binaries=True)
    catalog = built_in_code(tmp_path).build(host).discover()
    assert [stream.name for stream in catalog.streams] == ["rows"]
    assert nurt.ReadMode.FULL in catalog.streams[0].read_modes


def test_a_reset_of_a_stream_never_committed_is_refused(tmp_path: Path, connectors: Path) -> None:
    host = nurt.Host(connectors=connectors, allow_write=[tmp_path], trust_binaries=True)
    with pytest.raises(nurt.ConfigError) as refused:
        built_in_code(tmp_path).reset(host, ["rows"])
    assert refused.value.code == "stream_not_found"


def test_an_unknown_stream_in_the_builder_fails_the_build(tmp_path: Path, connectors: Path) -> None:
    host = nurt.Host(connectors=connectors, allow_write=[tmp_path], trust_binaries=True)
    document = generated("unknown", 10, tmp_path / "out.db")
    document["streams"] = [{"name": "absent", "write": "append"}]
    with pytest.raises(nurt.ConfigError):
        nurt.Pipeline.from_document(document).build(host)


def test_an_empty_include_is_a_restriction_the_plan_refuses(
    tmp_path: Path, connectors: Path
) -> None:
    host = nurt.Host(connectors=connectors, allow_write=[tmp_path], trust_binaries=True)
    document = generated("empty-include", 10, tmp_path / "out.db")
    document["streams"] = [{"name": "rows", "include": []}]
    with pytest.raises(nurt.ConfigError):
        nurt.Pipeline.from_document(document).build(host)


def test_a_connector_takes_its_id_alone_by_position() -> None:
    with pytest.raises(TypeError):
        nurt.Connector("sh.nurt.generator", {"seed": 1})  # type: ignore[misc]  # pyright: ignore[reportCallIssue]


def test_a_connector_shows_neither_its_configuration_nor_its_endpoint() -> None:
    shown = repr(
        nurt.Connector(
            "io.example.tickets",
            config={"token": "hunter2-secret"},
            endpoint="grpcs://user:hunter2-secret@host:7443",
        )
    )
    assert "hunter2-secret" not in shown
    assert "io.example.tickets" in shown


def test_a_write_mode_shows_what_it_writes() -> None:
    assert repr(nurt.merge("id")) == "WriteMode({'merge': {'key': ['id']}})"
    assert repr(nurt.append()) == "WriteMode('append')"


def test_a_stream_is_named_by_words_as_a_document_is() -> None:
    document = nurt.stream("t", read="full", write="replace")
    assert document.read == "full"
    assert document.write == "replace"


def test_a_stream_and_its_access_are_hashable() -> None:
    assert hash(nurt.stream("t", include=["id"], write=nurt.merge("id"))) is not None
    assert hash(nurt.Access(read=["/data"])) is not None


def test_a_column_and_defaults_with_a_mapping_for_their_nesting_are_hashable() -> None:
    column = nurt.Column(nested={"normalize": {"max_depth": 2}})
    defaults = nurt.Defaults(nested={"normalize": {"max_depth": 2}})
    assert hash(column) == hash(nurt.Column())
    assert hash(nurt.Column(hint={"decimal": {"precision": 10, "scale": 2}})) == hash(nurt.Column())
    assert hash(defaults) == hash(nurt.Defaults())
    assert column != nurt.Column()


def test_a_stream_with_a_mapping_for_its_nesting_is_hashable_and_still_compares() -> None:
    deep = nurt.stream("t", nested={"normalize": {"max_depth": 9}})
    stream = nurt.stream("t", nested={"normalize": {"max_depth": 2}})
    assert hash(stream) == hash(deep)
    assert stream != deep
    assert {stream} == {nurt.stream("t", nested={"normalize": {"max_depth": 2}})}


def test_a_single_column_or_path_is_one_entry_not_its_letters() -> None:
    document = nurt.pipeline(
        "single",
        source=nurt.Connector("sh.nurt.generator"),
        destination=nurt.Connector("sh.nurt.sqlite", access=nurt.Access(read="/data")),
        streams=[nurt.stream("t", include="id", exclude="secret")],
    ).document()
    assert document["streams"] == [{"name": "t", "include": ["id"], "exclude": ["secret"]}]
    assert document["destination"] == {
        "connector": "sh.nurt.sqlite",
        "access": {"read": ["/data"]},
    }


def test_a_path_like_grant_is_its_path() -> None:
    class Odd:
        def __fspath__(self) -> str:
            return "/really/here"

        def __str__(self) -> str:
            return "not-a-path"

    document = nurt.pipeline(
        "odd",
        source=nurt.Connector("sh.nurt.generator"),
        destination=nurt.Connector("sh.nurt.sqlite", access=nurt.Access(write=[Odd()])),
    ).document()
    assert document["destination"] == {
        "connector": "sh.nurt.sqlite",
        "access": {"write": ["/really/here"]},
    }


def test_text_beyond_the_basic_multilingual_plane_reaches_the_document(
    tmp_path: Path, connectors: Path
) -> None:
    host = nurt.Host(connectors=connectors, allow_write=[tmp_path], trust_binaries=True)
    document = generated("wide", 1, tmp_path / "out.db")
    wide = str(tmp_path / "out-\U0001f600.db")
    document["destination"] = {
        "connector": "sh.nurt.sqlite",
        "config": {"path": wide},
        "access": {"write": [str(tmp_path)]},
    }
    built = nurt.Pipeline.from_document(document).build(host).document()
    assert built["destination"] == document["destination"]


def test_a_lone_surrogate_is_refused_quoting_nothing(tmp_path: Path, connectors: Path) -> None:
    host = nurt.Host(connectors=connectors, allow_write=[tmp_path], trust_binaries=True)
    document = generated("lonely", 1, tmp_path / "out.db")
    document["destination"] = {
        "connector": "sh.nurt.sqlite",
        "config": {"path": "/secret-token-\udc80"},
    }
    with pytest.raises(nurt.ConfigError) as refused:
        nurt.Pipeline.from_document(document).build(host)
    assert refused.value.code == "document_invalid"
    assert "secret-token" not in str(refused.value)
    assert "secret-token" not in repr(refused.value)


def test_a_mask_key_written_out_is_refused_quoting_nothing(
    tmp_path: Path, connectors: Path
) -> None:
    host = nurt.Host(connectors=connectors, allow_write=[tmp_path], trust_binaries=True)
    document = generated("masked", 1, tmp_path / "out.db")
    mask: dict[str, Json] = {
        "mask": {"columns": ["name"], "with": "hmac_sha256", "key": "hunter2-literal"}
    }
    document["streams"] = [{"name": "rows", "transform": [mask]}]
    with pytest.raises(nurt.ConfigError) as refused:
        nurt.Pipeline.from_document(document).build(host)
    assert refused.value.code == "mask_key_literal"
    assert "hunter2-literal" not in str(refused.value)


def test_a_forked_child_is_refused(tmp_path: Path, connectors: Path) -> None:
    script = textwrap.dedent(
        f"""
        import os, sys, warnings
        warnings.simplefilter("ignore")
        import nurt
        sys.path.insert(0, {str(Path(__file__).parents[1])!r})
        from tests.documents import generated
        host = nurt.Host(
            connectors={str(connectors)!r},
            allow_write=[{str(tmp_path)!r}],
            trust_binaries=True,
        )
        document = generated("forked", 1, __import__("pathlib").Path({str(tmp_path / "out.db")!r}))
        nurt.Pipeline.from_document(document).build(host)
        child = os.fork()
        if child == 0:
            try:
                nurt.Pipeline.from_document(document).build(host)
            except nurt.InternalError:
                os._exit(0)
            os._exit(3)
        _, status = os.waitpid(child, 0)
        sys.exit(os.waitstatus_to_exitcode(status))
        """
    )
    finished = subprocess.run(
        [sys.executable, "-c", script], timeout=60, check=False, capture_output=True
    )
    assert finished.returncode == 0, finished.stderr
