"""D-090: the log events the crash and negative-control tests parse, and their exact keys."""

import io
import json

import pytest
import structlog
from redis.exceptions import ConnectionError as RedisConnectionError

from settlement_worker import events


def test_contract():
    assert {name: sorted(keys) for name, keys in events.EVENT_KEYS.items()} == {
        "fault_injected": ["correlation_id", "payment_id", "point"],
        "processor_called": ["attempt", "correlation_id", "decision", "offset", "partition", "payment_id", "topic"],
        "duplicate_skipped": ["consumer_group", "correlation_id", "event_id", "offset", "partition", "payment_id", "topic"],
        "payment_not_authorized": [
            "correlation_id", "event_id", "offset", "partition", "payment_id", "status", "topic",
        ],
        "payment_settled": [
            "correlation_id", "event_id", "lock_wait_ms", "offset", "partition", "payment_id", "topic", "transaction_id",
        ],
        "payment_released": [
            "correlation_id", "event_id", "lock_wait_ms", "offset", "partition", "payment_id", "topic", "transaction_id",
        ],
        "worker_started": [
            "balance_invalidation",
            "consumer_group",
            "correlation_id",
            "fault_point",
            "processor_outage",
            "reconcile_interval_ms",
            "reconcile_lease",
            "reconcile_lock_ttl_ms",
        ],
        "partitions_assigned": ["correlation_id", "partitions"],
        "processing_failed": ["correlation_id", "error", "offset", "partition", "topic"],
        "worker_stopped": ["correlation_id", "reason"],
        "worker_crashed": ["correlation_id", "error", "exception_class", "stack_trace"],
        "config_invalid": ["correlation_id", "error"],
        "version_unknown": ["correlation_id", "reason"],
        "metrics_listening": ["correlation_id", "host", "port"],
        "retry_scheduled": [
            "attempt",
            "correlation_id",
            "delay_ms",
            "error",
            "error_class",
            "offset",
            "partition",
            "sqlstate",
            "topic",
        ],
        "db_reconnected": ["attempt", "correlation_id", "current_user"],
        "offset_commit_failed": ["attempt", "correlation_id", "delay_ms", "error", "offset", "partition", "topic"],
        "message_dead_lettered": [
            "attempts",
            "correlation_id",
            "dlq_offset",
            "dlq_partition",
            "error",
            "error_class",
            "event_id",
            "offset",
            "partition",
            "topic",
        ],
        "processor_timeout": ["attempt", "correlation_id", "payment_id", "timeout_ms"],
        "reconciliation_completed": [
            "accounts",
            "as_of",
            "correlation_id",
            "drifted_accounts",
            "duration_ms",
            "escrow_drift",
            "global_sum",
            "max_transaction_id",
            "oldest_authorized_created_at",
            "run_id",
        ],
        "drift_detected": [
            "account_id",
            "account_type",
            "balance",
            "correlation_id",
            "drift",
            "entry_sum",
            "first_drift_as_of",
            "last_clean_as_of",
            "last_entry_id",
            "run_id",
        ],
        "reconciliation_failed": ["correlation_id", "error", "error_class", "run_id"],
        "cache_invalidation_failed": ["correlation_id", "exception_class", "payment_id"],
        "reconciliation_skipped": ["correlation_id", "lease_ttl_ms", "run_id"],
        "reconciliation_lock_unavailable": ["correlation_id", "exception_class", "run_id"],
    }


def test_exception_class_is_fully_qualified():
    """As ledger-api's Class.getName() (D-177); it also tells Redis's ConnectionError from Python's."""
    assert [events.exception_class(ex) for ex in (OSError(), ConnectionError(), RedisConnectionError())] == [
        "builtins.OSError", "builtins.ConnectionError", "redis.exceptions.ConnectionError",
    ]


def test_level_is_chosen_by_the_caller_and_checked():
    from structlog.testing import capture_logs

    with capture_logs() as logs:
        events.emit(structlog.get_logger(), events.CONFIG_INVALID, level="error", error="x", correlation_id=None)
    assert logs[0]["log_level"] == "error"
    with pytest.raises(ValueError, match="unknown level"):
        events.emit(structlog.get_logger(), events.CONFIG_INVALID, level="debug", error="x", correlation_id=None)


def test_unknown_event_is_refused():
    with pytest.raises(ValueError, match="unknown log event"):
        events.emit(structlog.get_logger(), "payment_done", payment_id="p", correlation_id=None)


@pytest.mark.parametrize(
    "fields",
    [
        {"payment_id": "p", "decision": "APPROVED"},
        {"payment_id": "p", "decision": "APPROVED", "correlation_id": None, "extra": 1},
    ],
    ids=["missing correlation_id", "extra key"],
)
def test_wrong_keys_are_refused(fields):
    with pytest.raises(ValueError, match="needs keys"):
        events.emit(structlog.get_logger(), events.PROCESSOR_CALLED, **fields)


def test_emitted_as_one_json_line():
    out = io.StringIO()
    structlog.configure(
        processors=[structlog.processors.add_log_level, structlog.processors.JSONRenderer()],
        logger_factory=structlog.PrintLoggerFactory(file=out),
    )
    try:
        events.emit(
            structlog.get_logger(),
            events.DUPLICATE_SKIPPED,
            event_id="e",
            payment_id="p",
            consumer_group="settlement-worker",
            topic="t",
            partition=0,
            offset=7,
            correlation_id=None,
        )
    finally:
        structlog.reset_defaults()
    lines = out.getvalue().splitlines()
    assert len(lines) == 1
    assert json.loads(lines[0]) == {
        "event": "duplicate_skipped",
        "level": "info",
        "event_id": "e",
        "payment_id": "p",
        "consumer_group": "settlement-worker",
        "topic": "t",
        "partition": 0,
        "offset": 7,
        "correlation_id": None,
    }
