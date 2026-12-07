"""JSON log lines on stdout, each flushed as it is written (D-090), with the keys every line has (D-156, D-159).

stdout to a pipe or a file is block-buffered, and os._exit (the fault injection, D-085) skips
flushing buffers, so a line that isn't flushed when it is written can be lost. The worker owns
that guarantee here instead of relying on how structlog's loggers happen to write.

service and version are added by a processor, not bound as context variables: a new thread starts with
an empty context, and its lines would lack them.

Everything else Python would print to stderr goes through the same writer as a framework line (event null,
D-156, D-178): stdlib logging (aiokafka, asyncio, ...) from WARNING up, Python warnings, exceptions that end
a thread, and exceptions Python can't raise (in __del__, for example). metrics.py does the same for its
server's request errors.
"""

import logging
import os
import re
import sys
import threading
import traceback
from collections import deque
from collections.abc import Callable, Mapping
from datetime import datetime, timezone

import structlog

from settlement_worker import events, timestamps

SERVICE_NAME = "settlement-worker"

UNKNOWN_VERSION = "unknown"
_SHA = re.compile(r"[0-9a-f]{7,40}")


def resolve_version(env: Mapping[str, str]) -> tuple[str, str | None]:
    """(version, why it is unknown) from GIT_SHA, by ledger-api's rule (D-156): 7-40 lowercase hex, else
    "unknown" with "unset" (or empty) or "invalid". A refused value is not kept."""
    sha = env.get("GIT_SHA")
    if not sha:
        return UNKNOWN_VERSION, "unset"
    return (sha, None) if _SHA.fullmatch(sha) else (UNKNOWN_VERSION, "invalid")


# One process runs one build: read once.
VERSION, _VERSION_UNKNOWN_REASON = resolve_version(os.environ)


class LineWriter:
    """A structlog logger that writes each rendered line to the current sys.stdout and flushes it.

    One thread writes at a time. A signal handler or a garbage collection can log while its own thread is
    already writing, and CPython's BufferedWriter refuses a nested write ("reentrant call inside"), so such a
    line is queued and the write in progress sends it next (D-178). The lock and queue are shared: every
    instance writes to the same stdout."""

    _lock = threading.RLock()
    _queue: deque[str] = deque()
    _writing = False

    def msg(self, message: str) -> None:
        cls = LineWriter
        with cls._lock:
            cls._queue.append(message)
            # Only a nested call finds _writing set. Checked again after it is cleared, for a line queued
            # between the last write and that moment.
            while cls._queue and not cls._writing:
                try:
                    cls._writing = True
                    while cls._queue:
                        line = cls._queue.popleft()
                        out = sys.stdout
                        out.write(line + "\n")
                        out.flush()
                finally:
                    cls._writing = False

    debug = info = warning = warn = error = critical = exception = fatal = log = msg


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def every_line(clock: Callable[[], datetime] = _utc_now):
    """The structlog processor for timestamp (D-097's format: structlog's own ISO stamper drops the fraction at
    0 microseconds), service and version."""

    def add(_logger, _method, event_dict):
        event_dict["timestamp"] = timestamps.utc_text(clock())
        event_dict["service"] = SERVICE_NAME
        event_dict["version"] = VERSION
        return event_dict

    return add


def configure(clock: Callable[[], datetime] = _utc_now) -> None:
    structlog.configure(
        processors=[
            structlog.processors.add_log_level,
            every_line(clock),
            structlog.processors.JSONRenderer(),
        ],
        logger_factory=lambda *args: LineWriter(),
        cache_logger_on_first_use=True,
    )
    _route_stdlib(FrameworkLines(clock))


def _level(levelno: int) -> str:
    """A stdlib level as the contract's: a custom one counts as the nearest standard level below it."""
    for floor, name in ((50, "critical"), (40, "error"), (30, "warning"), (20, "info")):
        if levelno >= floor:
            return name
    return "debug"


class FrameworkLines(logging.Handler):
    """The root handler, and the hooks' way to the same kind of line (D-178). Never raises: if a line can't be
    written, stdout is gone and there is nowhere else to report it."""

    def __init__(self, clock: Callable[[], datetime] = _utc_now) -> None:
        super().__init__()
        self._every_line = every_line(clock)
        self._render = structlog.processors.JSONRenderer()

    def createLock(self) -> None:  # noqa: N802 - logging's name
        """No lock of its own: LineWriter serializes. Two locks could deadlock, with one thread logging and
        another running a garbage collection that logs while it writes."""
        self.lock = None

    def handle(self, record: logging.LogRecord) -> bool:
        self.emit(record)
        return True

    def emit(self, record: logging.LogRecord) -> None:
        ex = record.exc_info[1] if record.exc_info else None
        try:
            message = record.getMessage()
        except Exception as bad_arguments:  # noqa: BLE001 - the library's mistake; its line still goes out
            message, ex = str(record.msg), bad_arguments
        self.line(record.name, _level(record.levelno), message, ex)

    def line(self, logger: str, level: str, message: str, ex: BaseException | None) -> None:
        try:
            fields = {"event": None, "level": level, "logger": logger, "message": message.rstrip("\n"), "correlation_id": None}
            if ex is not None:
                fields["stack_trace"] = "".join(traceback.format_exception(ex))
            LineWriter().msg(self._render(None, level, self._every_line(None, level, fields)))
        except Exception:  # noqa: BLE001,S110 - see the class docstring
            pass

    def thread_exception(self, args) -> None:
        """threading.excepthook. SystemExit ends a thread silently, as Python's own hook has it."""
        if issubclass(args.exc_type, SystemExit):
            return
        name = args.thread.name if args.thread is not None else "unknown"
        self.line("threading", "error", f"Exception in thread {name}", args.exc_value or args.exc_type())

    def unraisable(self, args) -> None:
        """sys.unraisablehook. logger names the object Python reports: the function, or else its type."""
        source = args.object if hasattr(args.object, "__qualname__") else type(args.object)
        name = f"{getattr(source, '__module__', None)}.{source.__qualname__}" if args.object is not None else "sys"
        self.line(name, "warning", args.err_msg or "Exception ignored", args.exc_value or args.exc_type())


def _route_stdlib(handler: FrameworkLines) -> None:
    root = logging.getLogger()
    for old in [h for h in root.handlers if isinstance(h, FrameworkLines)]:
        root.removeHandler(old)
    root.addHandler(handler)  # with a root handler, logging never uses lastResort
    root.setLevel(logging.WARNING)
    logging.captureWarnings(True)
    threading.excepthook = handler.thread_exception
    sys.unraisablehook = handler.unraisable


def warn_if_version_unknown(log) -> None:
    """version_unknown, once, just before worker_started: after the configuration, role and metrics port
    checks, so a refused start's only line is config_invalid (D-090, D-159)."""
    if _VERSION_UNKNOWN_REASON is not None:
        events.emit(
            log, events.VERSION_UNKNOWN, level="warning", reason=_VERSION_UNKNOWN_REASON, correlation_id=None
        )
