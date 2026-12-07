"""The entrypoint's guard (D-159), through the real main(): consumer.run is a stand-in that raises. The real
consumer loop's escape is tests/failure_modes/test_crash_guard.py's."""

import asyncio
import json
import signal

import pytest
import structlog

from settlement_worker import consumer, worker


@pytest.fixture
def main_raising(monkeypatch, capsys):
    """Runs main() with a consumer.run that raises ex; returns (result, its log lines). stderr stays empty."""
    monkeypatch.setenv("SETTLEMENT_WORKER_PASSWORD", "secret")
    for name in ("FAULT_POINT", "FAULT_PAYMENT_ID", "WORKER_STOP_ON_STDIN_EOF"):
        monkeypatch.delenv(name, raising=False)
    sigterm = signal.getsignal(signal.SIGTERM)

    def call(ex: BaseException):
        async def run(*_args):
            raise ex

        monkeypatch.setattr(consumer, "run", run)
        try:
            result = worker.main()
        except SystemExit as exit_:
            result = exit_
        out, err = capsys.readouterr()
        assert err == ""
        return result, [json.loads(line) for line in out.splitlines()]

    yield call
    signal.signal(signal.SIGTERM, sigterm)
    structlog.reset_defaults()


@pytest.mark.parametrize(
    "ex, exception_class",
    [
        (RuntimeError("boom"), "builtins.RuntimeError"),
        (KeyboardInterrupt("boom"), "builtins.KeyboardInterrupt"),
        (asyncio.CancelledError("boom"), "asyncio.exceptions.CancelledError"),
    ],
    ids=lambda value: value if isinstance(value, str) else "",
)
def test_an_escaped_exception_is_logged_and_exits_1(main_raising, ex, exception_class):
    result, lines = main_raising(ex)
    assert result == 1
    [line] = lines
    assert (line["event"], line["level"], line["correlation_id"]) == ("worker_crashed", "critical", None)
    assert (line["exception_class"], line["error"]) == (exception_class, f"{type(ex).__name__}: boom")
    assert "in run\n" in line["stack_trace"], "the raising frame"


def test_the_error_is_one_line_of_at_most_1_kib(main_raising):
    _, [line] = main_raising(RuntimeError("first\r\nsecond " + "é" * 2000))
    assert line["error"].startswith("RuntimeError: first second é")
    assert len(line["error"].encode("utf-8")) <= 1024


def test_system_exit_passes_through_unlogged(main_raising):
    result, lines = main_raising(SystemExit(2))
    assert isinstance(result, SystemExit) and result.code == 2
    assert lines == []
