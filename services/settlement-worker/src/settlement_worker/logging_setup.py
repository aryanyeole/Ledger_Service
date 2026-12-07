"""JSON log lines on stdout, each flushed as it is written (D-090), with the keys every line has (D-156, D-159).

stdout to a pipe or a file is block-buffered, and os._exit (the fault injection, D-085) skips
flushing buffers, so a line that isn't flushed when it is written can be lost. The worker owns
that guarantee here instead of relying on how structlog's loggers happen to write.

service and version are added by a processor, not bound as context variables: a new thread starts with
an empty context, and its lines would lack them.
"""

import os
import re
import sys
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
    """A structlog logger that writes each rendered line to the current sys.stdout and flushes it."""

    def msg(self, message: str) -> None:
        out = sys.stdout
        out.write(message + "\n")
        out.flush()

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


def warn_if_version_unknown(log) -> None:
    """version_unknown, once, just before worker_started: after the configuration, role and metrics port
    checks, so a refused start's only line is config_invalid (D-090, D-159)."""
    if _VERSION_UNKNOWN_REASON is not None:
        events.emit(
            log, events.VERSION_UNKNOWN, level="warning", reason=_VERSION_UNKNOWN_REASON, correlation_id=None
        )
