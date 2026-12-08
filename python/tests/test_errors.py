"""The exception classes."""

import builtins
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
