"""A connector's declared failures reach the engine as their kinds, with their retry hints."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path

import pytest

import nurt
from nurt import connector
from nurt.connector import (
    COLUMN_MISSING,
    LIMIT_EXCEEDED,
    PARTITION_ID_INVALID,
    PERMISSION_DENIED,
    SCHEMA_MISSING,
    STREAM_NAME_INVALID,
    TABLE_MISSING,
    TEXT_UNSTORABLE,
    TYPE_UNSTORABLE,
    VALUE_OUT_OF_RANGE,
    VALUE_UNREPRESENTABLE,
    InvalidConfig,
    InvalidData,
    RateLimited,
    Transient,
    in_quotes,
)


def into_sqlite(tmp_path: Path) -> nurt.Connector:
    return nurt.Connector(
        "sh.nurt.sqlite",
        config={"path": str(tmp_path / "out.db")},
        access=nurt.Access(write=[tmp_path]),
    )


def test_a_rate_limit_s_retry_after_is_the_engine_s_retry_delay(
    tmp_path: Path, connectors: Path
) -> None:
    calls: list[int] = []

    @nurt.connector.stream()
    def limited() -> Iterator[object]:
        calls.append(1)
        if len(calls) == 1:
            raise RateLimited("HTTP 429", retry_after=2.0, code="http_429")
        yield {"n": 1}

    host = nurt.Host(connectors=connectors, allow_write=[tmp_path], trust_binaries=True)
    run = (
        nurt.pipeline(
            "limited",
            source=limited,
            destination=into_sqlite(tmp_path),
            retry=nurt.Retry(max_attempts=3),
        )
        .build(host)
        .start()
    )
    events = run.events()
    assert run.wait().report.status is nurt.RunStatus.SUCCEEDED
    retries = [
        event.detail
        for event in events
        if isinstance(event, nurt.Event) and event.kind == "retrying"
    ]
    assert retries, "the rate limit was retried"
    waited = retries[0]["retry_in"]
    assert isinstance(waited, dict)
    seconds = waited["secs"]
    assert isinstance(seconds, int)
    assert seconds >= 2


def test_invalid_data_fails_the_run_as_data_and_is_not_retried(
    tmp_path: Path, connectors: Path
) -> None:
    @nurt.connector.stream()
    def malformed() -> Iterator[object]:
        raise InvalidData("row 7 has no id", code="missing_id")
        yield {}

    host = nurt.Host(connectors=connectors, allow_write=[tmp_path], trust_binaries=True)
    built = nurt.pipeline(
        "malformed",
        source=malformed,
        destination=into_sqlite(tmp_path),
        retry=nurt.Retry(max_attempts=3),
    )
    with pytest.raises(nurt.SourceError) as raised:
        built.build(host).run()
    report = raised.value.report()
    assert report.connector_code == "missing_id"
    assert report.connector_hint is None
    assert report.causes == ("row 7 has no id",)
    assert not raised.value.retryable


def test_a_failure_s_hint_reaches_the_report_as_the_connector_s_apart_from_its_message(
    tmp_path: Path, connectors: Path
) -> None:
    @nurt.connector.stream()
    def unlisted() -> Iterator[object]:
        raise InvalidConfig("the schema is not listed", hint="list fewer schemas\x1b[2J")
        yield {}

    host = nurt.Host(connectors=connectors, allow_write=[tmp_path], trust_binaries=True)
    built = nurt.pipeline("unlisted", source=unlisted, destination=into_sqlite(tmp_path))
    with pytest.raises(nurt.ConfigError) as raised:
        built.build(host).run()
    report = raised.value.report()
    assert report.connector_hint == "list fewer schemas\\u{1b}[2J"
    assert report.causes == ("the schema is not listed",)


@pytest.mark.parametrize("code", ["HTTP 429", "Http429", "", "rate limited", "naïve"])
def test_a_failure_s_code_is_one_the_protocol_admits(code: str) -> None:
    with pytest.raises(ValueError, match="code"):
        RateLimited("slow down", code=code)


def test_a_code_of_lower_case_letters_digits_and_separators_is_kept() -> None:
    assert Transient("the API is restarting", code="api.down-1_2").code == "api.down-1_2"


@pytest.mark.parametrize("code", ["connector_lost", "deadline_exceeded", "tls", "transport"])
def test_a_failure_may_not_take_a_code_the_host_keeps_for_itself(code: str) -> None:
    with pytest.raises(ValueError, match="host"):
        Transient("the API is restarting", code=code)


@pytest.mark.parametrize("hint", ["", "  ", " \t\n"])
def test_an_empty_hint_is_no_hint(hint: str) -> None:
    assert InvalidConfig("the schema is not listed", hint=hint).hint is None


@pytest.mark.parametrize("hint", [3, b"list fewer schemas", ["list fewer schemas"]])
def test_a_hint_that_is_not_text_is_refused(hint: object) -> None:
    with pytest.raises(TypeError, match="hint"):
        InvalidConfig("the schema is not listed", hint=hint)  # pyright: ignore[reportArgumentType]


def test_context_names_the_subject_and_keeps_the_class_the_code_the_wait_and_the_hint() -> None:
    raised = RateLimited("slow down", retry_after=2.5, code="api.limit", hint="ask less often")
    named = raised.context("table orders")
    assert type(named) is RateLimited
    assert str(named) == "table orders: slow down"
    assert (named.code, named.retry_after, named.hint) == ("api.limit", 2.5, "ask less often")
    assert str(raised) == "slow down"
    refused = InvalidData("the value is too long", code=LIMIT_EXCEEDED).context("column note")
    assert (type(refused), refused.code) == (InvalidData, LIMIT_EXCEEDED)


def test_with_kind_makes_a_failure_of_another_kind_keeping_its_words_code_wait_and_hint() -> None:
    refused = InvalidData("0A000: cached plan must not change result type", hint="connect again")
    refused.code = "pg.value_refused"
    stale = refused.context("a statement kept prepared").with_kind(Transient)
    assert type(stale) is Transient
    assert str(stale) == "a statement kept prepared: 0A000: cached plan must not change result type"
    assert (stale.code, stale.hint) == ("pg.value_refused", "connect again")
    assert type(refused) is InvalidData
    limited = refused.with_kind(RateLimited)
    assert (type(limited), limited.retry_after) == (RateLimited, None)
    waited = RateLimited("slow down", retry_after=2.5).with_kind(InvalidConfig)
    assert (type(waited), str(waited)) == (InvalidConfig, "slow down")
    assert getattr(waited, "retry_after", None) == 2.5


@pytest.mark.parametrize("kind", [ValueError, Exception, "Transient", 3, None])
def test_with_kind_refuses_what_is_no_class_of_failure(kind: object) -> None:
    with pytest.raises(TypeError, match="kind"):
        InvalidData("refused").with_kind(kind)  # pyright: ignore[reportArgumentType]


def test_a_re_kinded_failure_reaches_the_host_as_its_new_kind_with_its_code_and_hint(
    tmp_path: Path, connectors: Path
) -> None:
    @nurt.connector.stream()
    def restarting() -> Iterator[object]:
        refused = Transient("the API is restarting", code="api.down", hint="ask again later")
        raise refused.with_kind(InvalidConfig)
        yield {}

    host = nurt.Host(connectors=connectors, allow_write=[tmp_path], trust_binaries=True)
    built = nurt.pipeline("restarting", source=restarting, destination=into_sqlite(tmp_path))
    with pytest.raises(nurt.ConfigError) as raised:
        built.build(host).run()
    report = raised.value.report()
    assert (report.connector_code, report.connector_hint) == ("api.down", "ask again later")
    assert report.causes == ("the API is restarting",)
    assert not raised.value.retryable


def test_a_wait_a_re_kind_kept_is_the_engine_s_retry_delay(
    tmp_path: Path, connectors: Path
) -> None:
    calls: list[int] = []

    @nurt.connector.stream()
    def limited() -> Iterator[object]:
        calls.append(1)
        if len(calls) == 1:
            waited = RateLimited("HTTP 429", retry_after=2.0, code="http_429")
            raise waited.with_kind(Transient).with_kind(RateLimited)
        yield {"n": 1}

    host = nurt.Host(connectors=connectors, allow_write=[tmp_path], trust_binaries=True)
    run = (
        nurt.pipeline(
            "limited",
            source=limited,
            destination=into_sqlite(tmp_path),
            retry=nurt.Retry(max_attempts=3),
        )
        .build(host)
        .start()
    )
    events = run.events()
    assert run.wait().report.status is nurt.RunStatus.SUCCEEDED
    retries = [
        event.detail
        for event in events
        if isinstance(event, nurt.Event) and event.kind == "retrying"
    ]
    assert retries, "the rate limit was retried"
    waited = retries[0]["retry_in"]
    assert isinstance(waited, dict)
    seconds = waited["secs"]
    assert isinstance(seconds, int)
    assert seconds >= 2


def test_the_codes_of_refused_values_are_the_rust_sdk_s() -> None:
    codes = (
        LIMIT_EXCEEDED,
        TYPE_UNSTORABLE,
        TEXT_UNSTORABLE,
        VALUE_OUT_OF_RANGE,
        VALUE_UNREPRESENTABLE,
    )
    assert codes == (
        "limit_exceeded",
        "type_unstorable",
        "text_unstorable",
        "value_out_of_range",
        "value_unrepresentable",
    )


def test_the_codes_of_what_a_connector_cannot_reach_are_the_rust_sdk_s() -> None:
    codes = (
        SCHEMA_MISSING,
        TABLE_MISSING,
        COLUMN_MISSING,
        PERMISSION_DENIED,
        STREAM_NAME_INVALID,
        PARTITION_ID_INVALID,
    )
    assert codes == (
        "schema_missing",
        "table_missing",
        "column_missing",
        "permission_denied",
        "stream_name_invalid",
        "partition_id_invalid",
    )


def test_the_codes_of_a_connection_and_a_configuration_are_the_rust_sdk_s() -> None:
    texts = (
        "config_invalid",
        "cursor_invalid",
        "database_missing",
        "value_refused",
        "connection_lost",
        "login_failed",
        "login_method_refused",
        "tls_untrusted",
        "tls_unavailable",
        "tls_handshake_failed",
        "too_many_connections",
        "out_of_resources",
        "disk_full",
        "server_encoding_unsupported",
        "server_read_only",
        "lock_timeout",
        "statement_timeout",
        "transaction_timeout",
        "deadlock",
        "serialization_failed",
        "statement_stale",
    )
    for text in texts:
        name = text.upper()
        assert getattr(connector, name) == text, name
        assert name in connector.__all__, name


def test_a_failure_is_about_one_subject_shown_once_and_first() -> None:
    refused = InvalidData("holds a NUL", code="text_unstorable").context('column "note"')
    about = refused.with_subject('table "orders"').with_subject('stream "orders"')
    assert str(about) == 'table "orders": column "note": holds a NUL'
    assert about.subject == 'table "orders"'
    read = about.context("reading the rows")
    assert str(read) == 'table "orders": reading the rows: column "note": holds a NUL'
    assert read.with_subject("").subject == 'table "orders"'
    assert InvalidData("refused").with_subject("").subject is None


def test_without_hint_drops_the_hint_and_keeps_the_rest() -> None:
    refused = InvalidConfig("refused", code="permission_denied", hint="grant it")
    held = refused.context("table orders").with_kind(Transient).without_hint()
    assert isinstance(held, Transient)
    assert (held.code, held.hint, str(held)) == ("permission_denied", None, "table orders: refused")


def test_a_failure_made_rate_limited_carries_the_wait_it_is_given() -> None:
    limited = Transient("too many clients").with_kind(RateLimited).with_retry_after(5.0)
    assert limited.retry_after == 5.0
    assert limited.with_retry_after(None).retry_after == 5.0
    assert limited.with_retry_after(9.0).retry_after == 9.0


def test_in_quotes_names_a_value_as_the_rust_sdk_does() -> None:
    assert in_quotes("orders") == '"orders"'
    # What would end the quotes, start an escape or deceive a reader is named by an escape.
    assert in_quotes('a"b\\c\u202e') == '"a\\"b\\\\c\\u{202e}"'
    assert in_quotes(7) == '"7"'
    cut = in_quotes("x" * 1000)
    assert len(cut.encode()) <= 128
    assert cut.endswith('\u2026"')
