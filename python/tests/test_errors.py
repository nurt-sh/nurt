"""The exception classes."""

import builtins
import dataclasses
import pickle

import nurt

KINDS = (
    nurt.ConfigError,
    nurt.SchemaError,
    nurt.SourceError,
    nurt.DestinationError,
    nurt.TransformError,
    nurt.FencedError,
    nurt.MemoryBudgetError,
    nurt.StoppedError,
    nurt.InternalError,
)


def test_each_kind_is_an_error() -> None:
    for kind in KINDS:
        assert issubclass(kind, nurt.Error)
        assert issubclass(kind, Exception)


def test_an_error_survives_a_pickle() -> None:
    report = nurt.ErrorReport(
        kind="source",
        origin="source",
        stream="orders",
        code="source_failed",
        connector_code="tickets.api_error",
        connector_hint="ask the API's owner for a higher quota",
        message="stream orders failed",
        causes=("gone",),
        retryable=True,
    )
    restored = pickle.loads(pickle.dumps(nurt.SourceError(report)))  # noqa: S301
    assert isinstance(restored, nurt.SourceError)
    assert restored.report() == report
    assert str(restored) == "stream orders failed: gone"
    assert restored.__notes__ == [
        "the source's code: tickets.api_error",
        "the source's hint: ask the API's owner for a higher quota",
        "the host's code: source_failed",
    ]


def test_an_error_notes_each_code_under_who_gave_it_and_the_connector_s_hint() -> None:
    """A traceback ends with these notes, as a Rust program's printed error says them."""
    report = nurt.ErrorReport(
        kind="config",
        origin="destination",
        stream=None,
        code="handshake_failed",
        connector_code="table_owned",
        connector_hint="drop the table, or name another",
        message="placing the destination: connector `x` did not connect",
        causes=(),
        retryable=False,
    )
    assert nurt.ConfigError(report).__notes__ == [
        "the destination's code: table_owned",
        "the destination's hint: drop the table, or name another",
        "the host's code: handshake_failed",
    ]
    engine = dataclasses.replace(
        report, origin="engine", code="state_invalid", connector_code=None, connector_hint=None
    )
    assert nurt.Error(engine).__notes__ == ["the engine's code: state_invalid"]
    bare = dataclasses.replace(engine, code=None)
    assert not hasattr(nurt.Error(bare), "__notes__")


def test_no_class_shadows_a_built_in() -> None:
    for kind in (nurt.Error, *KINDS):
        assert not hasattr(builtins, kind.__name__), kind.__name__


def test_an_error_says_the_first_cause_its_message_does_not_already_say() -> None:
    report = nurt.ErrorReport(
        kind="config",
        origin="source",
        stream=None,
        code="connector_refused",
        connector_code="config_invalid",
        connector_hint=None,
        message="placing the source: connector `x` did not connect",
        causes=("connector `x` did not connect", "config field pages: its value is wrong"),
        retryable=False,
    )
    expected = (
        "placing the source: connector `x` did not connect: config field pages: its value is wrong"
    )
    assert str(nurt.ConfigError(report)) == expected
