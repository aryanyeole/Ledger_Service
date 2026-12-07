"""The keys every worker log line has (D-156, D-159): the timestamp's fixed width and GIT_SHA's rule."""

import json
from datetime import datetime, timezone

import pytest
import structlog

from settlement_worker import events, logging_setup

SHA = "0123456789abcdef0123456789abcdef01234567"


def test_timestamp_keeps_six_digits_at_microsecond_0(capsys):
    logging_setup.configure(clock=lambda: datetime(2026, 12, 7, 10, 11, 12, 0, tzinfo=timezone.utc))
    try:
        events.emit(structlog.get_logger(), events.WORKER_STOPPED, reason="probe", correlation_id=None)
    finally:
        structlog.reset_defaults()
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
