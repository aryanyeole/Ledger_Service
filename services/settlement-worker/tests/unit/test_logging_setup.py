"""The keys every worker log line has (D-156, D-159), the line writer under nested and concurrent writes, and
stdlib records as framework lines (D-178). The whole worker's output is test_worker_stdlib_logging.py's."""

import io
import json
import logging
import sys
import threading
from datetime import datetime, timezone

import pytest
import structlog

from settlement_worker import events, logging_setup

SHA = "0123456789abcdef0123456789abcdef01234567"


def test_timestamp_keeps_six_digits_at_microsecond_0(capsys, restore_logging):
    logging_setup.configure(clock=lambda: datetime(2026, 12, 7, 10, 11, 12, 0, tzinfo=timezone.utc))
    events.emit(structlog.get_logger(), events.WORKER_STOPPED, reason="probe", correlation_id=None)
    assert json.loads(capsys.readouterr().out)["timestamp"] == "2026-12-07T10:11:12.000000Z"


@pytest.mark.parametrize(
    "env, expected",
    [
        ({"GIT_SHA": SHA}, (SHA, None)),
        ({"GIT_SHA": SHA[:7]}, (SHA[:7], None)),
        ({}, ("unknown", "unset")),
        ({"GIT_SHA": ""}, ("unknown", "unset")),
        ({"GIT_SHA": SHA[:6]}, ("unknown", "invalid")),
        ({"GIT_SHA": SHA + "0"}, ("unknown", "invalid")),
        ({"GIT_SHA": SHA.upper()}, ("unknown", "invalid")),
        ({"GIT_SHA": SHA + "\n"}, ("unknown", "invalid")),
        ({"GIT_SHA": "main"}, ("unknown", "invalid")),
    ],
)
def test_version_from_git_sha(env, expected):
    assert logging_setup.resolve_version(env) == expected


class LoggingStream(io.RawIOBase):
    """Below a real TextIOWrapper and BufferedWriter: its first write() runs `during`, as a signal that interrupts
    the write system call would."""

    def __init__(self, during) -> None:
        self.data = b""
        self._during = during

    def writable(self) -> bool:
        return True

    def write(self, chunk) -> int:
        if self._during is not None:
            during, self._during = self._during, None
            during()
        self.data += bytes(chunk)
        return len(chunk)


def _stdout(raw) -> io.TextIOWrapper:
    return io.TextIOWrapper(io.BufferedWriter(raw), encoding="utf-8", newline="")


def test_cpython_refuses_a_nested_write():
    """Why LineWriter queues: remove the queue if this ever stops raising."""
    stream = _stdout(LoggingStream(lambda: (stream.write("inner\n"), stream.flush())))
    stream.write("outer\n")
    with pytest.raises(RuntimeError, match="reentrant call"):
        stream.flush()


def test_a_line_logged_during_a_write_follows_it_whole(monkeypatch):
    def during() -> None:
        logging_setup.LineWriter().msg("inner 1")
        logging_setup.LineWriter().msg("inner 2")

    raw = LoggingStream(during)
    monkeypatch.setattr(sys, "stdout", _stdout(raw))
    logging_setup.LineWriter().msg("outer")
    assert raw.data == b"outer\ninner 1\ninner 2\n"
    logging_setup.LineWriter().msg("next")
    assert raw.data.endswith(b"inner 2\nnext\n")


def test_a_failed_write_does_not_block_later_lines(monkeypatch):
    def broken() -> None:
        raise BrokenPipeError("gone")

    monkeypatch.setattr(sys, "stdout", _stdout(LoggingStream(broken)))
    with pytest.raises(BrokenPipeError):
        logging_setup.LineWriter().msg("lost")
    raw = LoggingStream(None)
    monkeypatch.setattr(sys, "stdout", _stdout(raw))
    logging_setup.LineWriter().msg("after")
    assert raw.data == b"after\n"


def test_threads_write_whole_lines(monkeypatch):
    raw = LoggingStream(None)
    monkeypatch.setattr(sys, "stdout", _stdout(raw))
    lines = {f"{n}-{i}-" + "x" * 5000 for n in range(8) for i in range(50)}

    def write(n: int) -> None:
        for line in lines:
            if line.startswith(f"{n}-"):
                logging_setup.LineWriter().msg(line)

    threads = [threading.Thread(target=write, args=(n,)) for n in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(30)
    written = raw.data.decode().splitlines()
    assert len(written) == 400 and set(written) == lines


@pytest.mark.parametrize(
    "levelno, level",
    [(5, "debug"), (10, "debug"), (20, "info"), (25, "info"), (30, "warning"), (40, "error"), (50, "critical"), (60, "critical")],
)
def test_stdlib_levels_map_to_the_contract(capsys, levelno, level):
    logging_setup.FrameworkLines().emit(logging.LogRecord("lib", levelno, __file__, 1, "n=%d", (1,), None))
    line = json.loads(capsys.readouterr().out)
    assert (line["event"], line["correlation_id"], line["logger"], line["message"], line["level"]) == (
        None, None, "lib", "n=1", level,
    )
    assert "stack_trace" not in line


def test_system_exit_in_a_thread_is_silent(capsys, restore_logging):
    logging_setup.configure()
    thread = threading.Thread(target=sys.exit)
    thread.start()
    thread.join(10)
    assert capsys.readouterr() == ("", "")
