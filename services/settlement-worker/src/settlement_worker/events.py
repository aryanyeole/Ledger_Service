"""The worker's log events: the observable contract of the crash and negative-control tests (D-090).

Every event name and its exact keys live here; emit() refuses anything else. Each event carries
correlation_id (CLAUDE.md: logs are JSON and carry correlation_id): the message's, or null for
worker-level events. Lines are written and flushed by logging_setup.LineWriter, which also adds the
keys every line has (docs/observability/log-contract.md). M6 may add keys, but never rename one; D-177
is the one exception.

error_class is a failure classification: the D-107 class, or in message_dead_lettered the D-111
dead-letter class. exception_class is an exception's fully qualified class name (D-177).
"""

from typing import Any, NamedTuple

FAULT_INJECTED = "fault_injected"
PROCESSOR_CALLED = "processor_called"
DUPLICATE_SKIPPED = "duplicate_skipped"
PAYMENT_NOT_AUTHORIZED = "payment_not_authorized"
PAYMENT_SETTLED = "payment_settled"
PAYMENT_RELEASED = "payment_released"
WORKER_STARTED = "worker_started"
PARTITIONS_ASSIGNED = "partitions_assigned"
PROCESSING_FAILED = "processing_failed"
WORKER_STOPPED = "worker_stopped"
WORKER_CRASHED = "worker_crashed"
CONFIG_INVALID = "config_invalid"
VERSION_UNKNOWN = "version_unknown"
METRICS_LISTENING = "metrics_listening"
RETRY_SCHEDULED = "retry_scheduled"
DB_RECONNECTED = "db_reconnected"
OFFSET_COMMIT_FAILED = "offset_commit_failed"
MESSAGE_DEAD_LETTERED = "message_dead_lettered"
PROCESSOR_TIMEOUT = "processor_timeout"
RECONCILIATION_COMPLETED = "reconciliation_completed"
DRIFT_DETECTED = "drift_detected"
RECONCILIATION_FAILED = "reconciliation_failed"
CACHE_INVALIDATION_FAILED = "cache_invalidation_failed"
RECONCILIATION_SKIPPED = "reconciliation_skipped"
RECONCILIATION_LOCK_UNAVAILABLE = "reconciliation_lock_unavailable"


# settlement_record_duration_seconds{outcome} (D-182): how one processing attempt ended. The first four are
# settlement.Outcome's values; own_event is the worker's own payment.settled or payment.failed; offset_commit_failed is
# a failed offset commit on any path (a recommit isn't an attempt, D-107). An attempt that ends the process (fatal,
# exit 1; a refused reconnect, exit 2) isn't observed.
OWN_EVENT = "own_event"
DEAD_LETTERED = "dead_lettered"
RETRIED = "retried"
OFFSET_COMMIT_FAILED_OUTCOME = "offset_commit_failed"
RECORD_OUTCOMES = (
    "settled",
    "released",
    "duplicate_skipped",
    "payment_not_authorized",
    OWN_EVENT,
    DEAD_LETTERED,
    RETRIED,
    OFFSET_COMMIT_FAILED_OUTCOME,
)


class RecordPosition(NamedTuple):
    """Where the consumed record sits on Kafka. ledger-api's outbox_published names the same three values for
    each copy it sent, so a worker line leads back to its relay line (D-156, D-159)."""

    topic: str
    partition: int
    offset: int


_POSITION = set(RecordPosition._fields)

EVENT_KEYS: dict[str, frozenset[str]] = {
    FAULT_INJECTED: frozenset({"point", "payment_id", "correlation_id"}),
    PROCESSOR_CALLED: frozenset({"payment_id", "decision", "attempt", "correlation_id"} | _POSITION),
    DUPLICATE_SKIPPED: frozenset({"event_id", "payment_id", "consumer_group", "correlation_id"} | _POSITION),
    PAYMENT_NOT_AUTHORIZED: frozenset({"event_id", "payment_id", "status", "correlation_id"} | _POSITION),
    PAYMENT_SETTLED: frozenset({"event_id", "payment_id", "transaction_id", "lock_wait_ms", "correlation_id"} | _POSITION),
    PAYMENT_RELEASED: frozenset({"event_id", "payment_id", "transaction_id", "lock_wait_ms", "correlation_id"} | _POSITION),
    WORKER_STARTED: frozenset(
        {
            "consumer_group",
            "fault_point",
            "processor_outage",
            "reconcile_interval_ms",
            "balance_invalidation",
            "reconcile_lease",
            "reconcile_lock_ttl_ms",
            "correlation_id",
        }
    ),
    PARTITIONS_ASSIGNED: frozenset({"partitions", "correlation_id"}),
    PROCESSING_FAILED: frozenset({"topic", "partition", "offset", "error", "correlation_id"}),
    WORKER_STOPPED: frozenset({"reason", "correlation_id"}),
    # The entrypoint's guard (D-159): the only event with a stack_trace.
    WORKER_CRASHED: frozenset({"exception_class", "error", "stack_trace", "correlation_id"}),
    CONFIG_INVALID: frozenset({"error", "correlation_id"}),
    # GIT_SHA is unset or invalid (D-156, D-159): never the value.
    VERSION_UNKNOWN: frozenset({"reason", "correlation_id"}),
    METRICS_LISTENING: frozenset({"host", "port", "correlation_id"}),
    RETRY_SCHEDULED: frozenset(
        {"topic", "partition", "offset", "attempt", "delay_ms", "error_class", "sqlstate", "error", "correlation_id"}
    ),
    DB_RECONNECTED: frozenset({"attempt", "current_user", "correlation_id"}),
    OFFSET_COMMIT_FAILED: frozenset({"topic", "partition", "offset", "attempt", "delay_ms", "error", "correlation_id"}),
    MESSAGE_DEAD_LETTERED: frozenset(
        {"topic", "partition", "offset", "error_class", "attempts", "event_id", "error", "dlq_partition",
         "dlq_offset", "correlation_id"}
    ),
    PROCESSOR_TIMEOUT: frozenset({"payment_id", "attempt", "timeout_ms", "correlation_id"}),
    # Reconciliation (D-114): money as scale-4 strings, times in D-097's format. oldest_authorized_created_at is
    # null when no payment is AUTHORIZED (D-165).
    RECONCILIATION_COMPLETED: frozenset(
        {"run_id", "as_of", "accounts", "drifted_accounts", "global_sum", "escrow_drift", "max_transaction_id",
         "oldest_authorized_created_at", "duration_ms", "correlation_id"}
    ),
    DRIFT_DETECTED: frozenset(
        {"run_id", "account_id", "account_type", "balance", "entry_sum", "drift", "last_entry_id", "last_clean_as_of",
         "first_drift_as_of", "correlation_id"}
    ),
    RECONCILIATION_FAILED: frozenset({"run_id", "error_class", "error", "correlation_id"}),
    # Balance invalidation (D-142, D-152): never keys, account ids or values.
    CACHE_INVALIDATION_FAILED: frozenset({"payment_id", "exception_class", "correlation_id"}),
    # Reconciliation lease (D-144): a skipped tick made no DB call; an unavailable lease runs anyway (fail open).
    # exception_class is null when the 1 s bypass skipped the attempt: no Redis call, so no exception (D-177).
    RECONCILIATION_SKIPPED: frozenset({"run_id", "lease_ttl_ms", "correlation_id"}),
    RECONCILIATION_LOCK_UNAVAILABLE: frozenset({"run_id", "exception_class", "correlation_id"}),
}

LEVELS = frozenset({"info", "warning", "error", "critical"})


def exception_class(ex: BaseException) -> str:
    """Fully qualified, like ledger-api's Class.getName(): builtins.OSError, redis.exceptions.ConnectionError."""
    return f"{type(ex).__module__}.{type(ex).__qualname__}"


def emit(log: Any, name: str, *, level: str = "info", **fields: Any) -> None:
    """Log one contract event; the key set must match EVENT_KEYS exactly."""
    expected = EVENT_KEYS.get(name)
    if expected is None:
        raise ValueError(f"unknown log event: {name}")
    if set(fields) != expected:
        raise ValueError(f"{name} needs keys {sorted(expected)}, got {sorted(fields)}")
    if level not in LEVELS:
        raise ValueError(f"unknown level: {level}")
    getattr(log, level)(name, **fields)
