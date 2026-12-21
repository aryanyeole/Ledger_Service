"""The consume loop: offsets after the DB commit, retry in place, reconnect, pending offset commits,
dead letters, processor failures, fault points (D-014, D-081, D-085, D-107, D-108, D-109, D-111, D-112,
D-125, D-129).

Records are processed one at a time, in partition order. For each record:
  0. if the DB connection was lost, reconnect first (the role check runs again; a refusal exits 2);
  1. envelope.parse (D-102) and, for payment.authorized, the record key must equal
     data.payment_id. Both happen before the DB or the broker is touched;
  2. the worker's own payment.settled / payment.failed: commit offset+1, no DB write;
  3. payment.authorized: processor.call on every delivery, before the dedup check (its
     idempotency stays visible to the crash test), outside any DB transaction and under
     WORKER_PROCESSOR_TIMEOUT_MS (D-112) -> settlement.handle, which commits its own
     transaction (D-082) -> the balance invalidation, outside any transaction, bounded, never raising
     (D-148, D-152; only while Redis is configured and invalidation is on) -> commit offset+1.
     Committing the offset only after the DB commit means a crash between them redelivers the
     record, and the dedup row absorbs it (invariant 6); its duplicate_skipped invalidates again.
A failure is classified (failures.classify, D-107). Transient (indefinitely) and Unclassified (up
to WORKER_MAX_ATTEMPTS Unclassified failures; transient ones don't count, D-112) are retried in
place (D-108): a redelivery to self that seeks the
partition back to the record, pauses it, drops the rest of its fetched records and resumes it after
the backoff, while other partitions keep moving. A lost DB connection is terminated first, and
each re-run reconnects (D-109); a timeout or loss during COMMIT leaves the outcome unknown, and the
re-run's dedup decides. Poison (on its first failure) and an exhausted Unclassified are dead-lettered
(D-111): after the transaction has rolled back, the original record goes to the DLQ topic, the ack is
awaited, and only then is offset+1 committed; a DLQ produce that fails is DlqUnavailable, transient,
and the record is re-run with its attempt count kept. Fatal -> processing_failed and exit 1 without
committing. A failed offset commit is not a record failure (the
effect committed): never classified, never re-run; the offset stays pending, every assigned
partition is paused, and the worker keeps polling while it recommits on the D-108 schedule.
Records fetched but not processed stay uncommitted and are redelivered. A stop request is honoured
between records, during a backoff and while a commit is pending (within one getmany wait), never
between the DB commit and the offset commit.
Each attempt that _step runs is observed once in settlement_record_duration_seconds{outcome} (D-182), from entering
_step to the attempt's end, except one that ends the process (fatal, a refused reconnect). The observation is in
memory and comes after the offset commit; between the DB commit and the offset commit the only addition is
settlement.handle's in-memory authorize-to-terminal observation, so no I/O is added there (invariant 6).
Faults (tests only), for FAULT_PAYMENT_ID only: at AFTER_PROCESSOR_BEFORE_DB / AFTER_DB_BEFORE_INVALIDATION
(D-148, with or without Redis) / AFTER_DB_BEFORE_OFFSET log fault_injected, flush stdout and os._exit(86): no finally blocks, no LeaveGroup, no offset
commit, exactly like a crash. RAISE_BEFORE_COMMIT logs fault_injected and raises a RuntimeError
inside the settle transaction on every attempt (D-125). FAIL_OFFSET_COMMIT logs fault_injected and
fails the first two offset commits of the payment's record (D-129). ESCAPE_RUN logs fault_injected and
raises CancelledError from the loop before the record is processed, so it escapes run() (D-159).
"""

import asyncio
import contextlib
import enum
import logging
import os
import random
import sys
import time
import uuid
from collections.abc import Awaitable, Callable
from datetime import datetime, timezone

import asyncpg
import structlog
from aiokafka import AIOKafkaConsumer, ConsumerRebalanceListener, TopicPartition
from aiokafka.errors import KafkaError

from settlement_worker import balance_cache, dead_letter, db, envelope, events, failures, logging_setup, metrics, processor
from settlement_worker import reconcile, reconcile_lease, redis_client, settlement
from settlement_worker import dlq as dlq_module
from settlement_worker.config import (
    AFTER_DB_BEFORE_INVALIDATION,
    AFTER_DB_BEFORE_OFFSET,
    INVALIDATION_OFF,
    AFTER_PROCESSOR_BEFORE_DB,
    ESCAPE_RUN,
    FAIL_OFFSET_COMMIT,
    RAISE_BEFORE_COMMIT,
    Config,
)
from settlement_worker.envelope import AuthorizedEvent, InvalidEvent, OwnResultEvent
from settlement_worker.failures import ErrorClass
from settlement_worker.processor import ProcessorTimeout
from settlement_worker.retry import PendingCommits, RetryState, backoff_ms

EXIT_STOPPED = 0
EXIT_PROCESSING_ERROR = 1
EXIT_CONFIG = 2
EXIT_FAULT = 86

GETMANY_TIMEOUT_MS = 500

# One deadline for releasing everything the worker opened, on a startup exit or a stop (D-179).
SHUTDOWN_DEADLINE_SECONDS = 5

# FAIL_OFFSET_COMMIT fails this many commits of the payment's record, then commits are real (D-129).
FAILED_COMMITS = 2

_log = logging.getLogger(__name__)


def classify(record) -> AuthorizedEvent | OwnResultEvent:
    """Parse a record and check its key, touching neither the DB nor the broker."""
    if record.value is None:
        raise InvalidEvent("record has no value")
    event = envelope.parse(record.value)
    if isinstance(event, AuthorizedEvent):
        try:
            key = record.key.decode("utf-8") if record.key is not None else None
        except UnicodeDecodeError as ex:
            raise InvalidEvent("record key is not UTF-8") from ex
        if key is None or not envelope.CANONICAL_UUID.fullmatch(key) or uuid.UUID(key) != event.payment_id:
            raise InvalidEvent(f"record key {key!r} does not equal data.payment_id {event.payment_id}")
    return event


def _fault(config: Config, point: str, event: AuthorizedEvent) -> None:
    if config.fault_point == point and event.payment_id == config.fault_payment_id:
        events.emit(
            structlog.get_logger(),
            events.FAULT_INJECTED,
            point=point,
            payment_id=str(event.payment_id),
            correlation_id=event.correlation_id,
        )
        sys.stdout.flush()
        os._exit(EXIT_FAULT)


def _escape_run(config: Config, record) -> None:
    """The ESCAPE_RUN fault, for FAULT_PAYMENT_ID's payment.authorized record (D-159). Called outside _step, so
    the D-107 classifier never sees the exception; nothing of the record is processed or committed."""
    if config.fault_point != ESCAPE_RUN:
        return
    try:
        event = classify(record)
    except InvalidEvent:
        return  # poison: _step dead-letters it
    if not isinstance(event, AuthorizedEvent) or event.payment_id != config.fault_payment_id:
        return
    events.emit(
        structlog.get_logger(),
        events.FAULT_INJECTED,
        point=ESCAPE_RUN,
        payment_id=str(event.payment_id),
        correlation_id=event.correlation_id,
    )
    raise asyncio.CancelledError(f"fault {ESCAPE_RUN} for payment {event.payment_id}")


class OffsetCommitFailed(Exception):
    """The record's effect committed but its offset commit failed: not a record failure (D-107)."""


class Commits:
    """Offset commits and the pending ones (D-109): commit(), and on failure failed(), which
    schedules a recommit on the D-108 backoff; recommit_due() runs the due ones. Carries the
    FAIL_OFFSET_COMMIT target, so a recommit goes through the same fault check as the first try."""

    def __init__(self, consumer, config: Config, rng: random.Random) -> None:
        self._consumer = consumer
        self._config = config
        self._rng = rng
        self.pending = PendingCommits()
        self._fault_target: tuple[TopicPartition, int] | None = None
        self._fault_left = 0
        self._fault_payment: AuthorizedEvent | None = None

    def arm(self, tp: TopicPartition, offset: int, event: AuthorizedEvent) -> None:
        """FAIL_OFFSET_COMMIT: this record's commits are the ones that fail, once armed."""
        if self._config.fault_point != FAIL_OFFSET_COMMIT or event.payment_id != self._config.fault_payment_id:
            return
        if self._fault_target != (tp, offset):
            self._fault_target, self._fault_left = (tp, offset), FAILED_COMMITS
        self._fault_payment = event

    async def commit(self, tp: TopicPartition, offset: int) -> None:
        if self._fault_target == (tp, offset) and self._fault_left > 0:
            self._fault_left -= 1
            event = self._fault_payment
            events.emit(
                structlog.get_logger(),
                events.FAULT_INJECTED,
                point=FAIL_OFFSET_COMMIT,
                payment_id=str(event.payment_id),
                correlation_id=event.correlation_id,
            )
            raise OffsetCommitFailed(f"fault {FAIL_OFFSET_COMMIT} for {tp.topic}[{tp.partition}]@{offset}")
        try:
            await self._consumer.commit({tp: offset + 1})
        except KafkaError as ex:
            raise OffsetCommitFailed(f"offset commit failed for {tp.topic}[{tp.partition}]@{offset}: {ex!r}") from ex
        self.pending.committed(tp, offset)

    def failed(self, tp: TopicPartition, offset: int, ex: BaseException) -> None:
        attempt = self.pending.failed(tp, offset)
        delay = backoff_ms(
            attempt,
            base_ms=self._config.retry_base_ms,
            max_ms=self._config.retry_max_ms,
            jitter=self._config.retry_jitter,
            rng=self._rng,
        )
        self.pending.schedule(tp, time.monotonic_ns() + delay * 1_000_000)
        events.emit(
            structlog.get_logger(),
            events.OFFSET_COMMIT_FAILED,
            level="warning",
            topic=tp.topic,
            partition=tp.partition,
            offset=self.pending.offset(tp),
            attempt=attempt,
            delay_ms=delay,
            error=f"{type(ex).__name__}: {ex}",
            correlation_id=None,
        )

    async def recommit_due(self, now_ns: int) -> None:
        assigned = self._consumer.assignment()
        for tp, offset in self.pending.due(now_ns):
            if tp not in assigned:
                self.pending.revoked([tp])  # the new owner's redelivery goes through dedup
                continue
            try:
                await self.commit(tp, offset)
            except OffsetCommitFailed as ex:
                self.failed(tp, offset, ex)


def _raise_before_commit(config: Config, event: AuthorizedEvent):
    """The RAISE_BEFORE_COMMIT fault for FAULT_PAYMENT_ID, else None (D-125)."""
    if config.fault_point != RAISE_BEFORE_COMMIT or event.payment_id != config.fault_payment_id:
        return None

    def fault() -> None:
        events.emit(
            structlog.get_logger(),
            events.FAULT_INJECTED,
            point=RAISE_BEFORE_COMMIT,
            payment_id=str(event.payment_id),
            correlation_id=event.correlation_id,
        )
        raise RuntimeError(f"fault {RAISE_BEFORE_COMMIT} for payment {event.payment_id}")

    return fault


async def _call_processor(
    event: AuthorizedEvent, attempt: int, config: Config, position: events.RecordPosition
) -> processor.Decision:
    """D-112: the processor call, outside any DB transaction, under WORKER_PROCESSOR_TIMEOUT_MS. Only
    this deadline's expiry becomes ProcessorTimeout (after processor_timeout); a TimeoutError the
    call raises itself stays what it is (wait_for couldn't tell the two apart)."""
    timeout_ms = config.processor_timeout_ms
    try:
        async with asyncio.timeout(timeout_ms / 1000) as deadline:
            return await processor.call(
                event.payment_id,
                event.amount,
                attempt,
                timeout_ms=timeout_ms,
                outage=config.processor_outage,
                position=position,
                correlation_id=event.correlation_id,
            )
    except TimeoutError as ex:
        if not deadline.expired():
            raise
        events.emit(
            structlog.get_logger(),
            events.PROCESSOR_TIMEOUT,
            level="warning",
            payment_id=str(event.payment_id),
            attempt=attempt,
            timeout_ms=timeout_ms,
            correlation_id=event.correlation_id,
        )
        raise ProcessorTimeout(f"processor did not answer within {timeout_ms} ms (attempt {attempt})") from ex


async def process_record(
    record,
    *,
    session: db.DbSession,
    consumer,
    config: Config,
    commits: Commits,
    attempt: int,
    invalidator: balance_cache.BalanceInvalidator | None = None,
) -> str:
    """attempt: this run's number (D-108, D-112), passed to the processor. invalidator: present while Redis is
    configured and invalidation is on (D-148, D-152). After settlement.handle returns (a committed outcome for a
    known payment: every exception path leaves before this point), in this order: AFTER_DB_BEFORE_INVALIDATION,
    the invalidation (never raises, bounded), AFTER_DB_BEFORE_OFFSET, the offset commit. Returns the record's
    outcome (events.RECORD_OUTCOMES, D-182): own_event or settlement.handle's."""
    event = classify(record)
    tp = TopicPartition(record.topic, record.partition)
    if isinstance(event, OwnResultEvent):
        await commits.commit(tp, record.offset)
        return events.OWN_EVENT
    position = events.RecordPosition(record.topic, record.partition, record.offset)
    decision = await _call_processor(event, attempt, config, position)
    _fault(config, AFTER_PROCESSOR_BEFORE_DB, event)
    try:
        outcome = await settlement.handle(
            session.conn,
            event,
            decision,
            consumer_group=config.consumer_group,
            topic=config.topic,
            lock_timeout=config.lock_timeout,
            position=position,
            before_commit=_raise_before_commit(config, event),
        )
    except Exception as ex:  # noqa: BLE001 - only DB call sites wrap their timeouts (D-109)
        failure = db.as_db_failure(ex)
        if failure is ex:
            raise
        raise failure from ex
    _fault(config, AFTER_DB_BEFORE_INVALIDATION, event)
    if invalidator is not None:
        await invalidator.after_commit(event)
    _fault(config, AFTER_DB_BEFORE_OFFSET, event)
    commits.arm(tp, record.offset, event)
    await commits.commit(tp, record.offset)
    return outcome.value


class Step(enum.Enum):
    OK = "ok"
    RETRY = "retry"
    FATAL = "fatal"
    REFUSED = "refused"


async def _step(
    record,
    tp: TopicPartition,
    *,
    session: db.DbSession,
    consumer,
    config: Config,
    state: RetryState,
    commits,
    dlq,
    rng,
    invalidator: balance_cache.BalanceInvalidator | None = None,
) -> Step:
    """One record: reconnect if the connection was lost, process it; on failure, classify it and
    dead-letter it, schedule a retry in place, or fail. The attempt is observed once in
    settlement_record_duration_seconds (D-182), unless it ends the process (FATAL, REFUSED)."""
    started = time.perf_counter_ns()

    def ended(step: Step, outcome: str) -> Step:
        metrics.HISTOGRAMS.record_processed(outcome, time.perf_counter_ns() - started)
        return step

    log = structlog.get_logger()
    try:
        if session.broken:
            await session.reconnect()
        outcome = await process_record(
            record, session=session, consumer=consumer, config=config, commits=commits,
            attempt=state.attempts(tp, record.offset) + 1, invalidator=invalidator,
        )
    except db.WorkerRoleError as ex:
        events.emit(log, events.CONFIG_INVALID, level="error", error=str(ex), correlation_id=None)
        return Step.REFUSED
    except OffsetCommitFailed as ex:
        # Not a record failure: the effect committed, so it is never classified or re-run (D-107).
        # The offset stays pending; the loop pauses and recommits it (D-109).
        commits.failed(tp, record.offset, ex)
        state.succeeded(tp, record.offset)
        return ended(Step.OK, events.OFFSET_COMMIT_FAILED_OUTCOME)
    except Exception as ex:  # noqa: BLE001 - classified below (D-107)
        # settlement.handle's transaction context has exited by now (rolled back, or its outcome
        # unknown if the COMMIT itself failed), so no row or account lock is held during the backoff
        # that may follow (D-108). A lost connection is terminated before anything else (D-109).
        failure = failures.classify(ex, connection_closed=session.closed())
        if failure.connection:
            session.drop()
        attempt = state.failed(tp, record.offset)
        if failure.error_class is ErrorClass.FATAL:
            _processing_failed(log, record, ex)
            return Step.FATAL
        # Exhaustion counts Unclassified failures only (D-112): a long outage or lock storm doesn't
        # leave the record one unclassified error away from the DLQ. attempt counts every run.
        exhausted = (
            failure.error_class is ErrorClass.UNCLASSIFIED
            and state.failed_unclassified(tp, record.offset) >= config.max_attempts
        )
        if failure.error_class is ErrorClass.POISON or exhausted:
            try:
                landed = await _dead_letter(
                    record, tp, ex, attempt, failure=failure, config=config, commits=commits, dlq=dlq
                )
            except dlq_module.DlqUnavailable as unavailable:
                # Transient (D-111): re-run the record later, its attempt count kept; no offset commit.
                return ended(
                    _schedule_retry(
                        record, tp, unavailable, failures.classify(unavailable), attempt,
                        consumer=consumer, config=config, state=state, rng=rng,
                    ),
                    events.RETRIED,
                )
            state.succeeded(tp, record.offset)
            return ended(Step.OK, events.DEAD_LETTERED if landed else events.OFFSET_COMMIT_FAILED_OUTCOME)
        return ended(
            _schedule_retry(record, tp, ex, failure, attempt, consumer=consumer, config=config, state=state, rng=rng),
            events.RETRIED,
        )
    state.succeeded(tp, record.offset)
    return ended(Step.OK, outcome)


def _schedule_retry(record, tp, ex, failure, attempt, *, consumer, config: Config, state: RetryState, rng) -> Step:
    """D-108: retry_scheduled, the counter, then seek back to the record and pause its partition."""
    delay = backoff_ms(
        attempt, base_ms=config.retry_base_ms, max_ms=config.retry_max_ms, jitter=config.retry_jitter, rng=rng
    )
    events.emit(
        structlog.get_logger(),
        events.RETRY_SCHEDULED,
        level="error" if failure.sqlstate == "40P01" else "warning",
        topic=record.topic,
        partition=record.partition,
        offset=record.offset,
        attempt=attempt,
        delay_ms=delay,
        error_class=failure.error_class.value,
        sqlstate=failure.sqlstate,
        error=f"{type(ex).__name__}: {ex}",
        correlation_id=_correlation_id(record),
    )
    metrics.RETRIES.labels(error_class=failure.error_class.value, sqlstate=failure.sqlstate or "").inc()
    # Redelivery to self: back to this record, paused until the backoff ends.
    consumer.seek(tp, record.offset)
    consumer.pause(tp)
    state.schedule(tp, time.monotonic_ns() + delay * 1_000_000)
    return Step.RETRY


def _dead_letter_class(ex: BaseException) -> str:
    """dlq.error_class: the poison's own type, or Unclassified."""
    if isinstance(ex, (InvalidEvent, settlement.UnknownPayment, settlement.EventMismatch)):
        return type(ex).__name__
    return "Unclassified"


async def _dead_letter(record, tp: TopicPartition, ex: BaseException, attempts: int, *, failure, config: Config,
                       commits, dlq) -> bool:
    """D-111, in this order, after the settle transaction has rolled back: produce the original
    record to the DLQ and await its ack (DlqUnavailable if it fails or runs out of time), then
    message_dead_lettered and the counter, then commit offset+1 through the normal commit path (a
    failed commit becomes a pending commit, D-109). Never inside a DB transaction. dlq.event_id and
    the event's correlation_id come from the envelope whenever it parses, independently of the
    checks after it (the record key, the payment row); if it doesn't parse, both stay absent (BUG-007).
    Returns whether the offset commit landed (D-182's outcome)."""
    try:
        event = envelope.parse(record.value) if record.value is not None else None
    except InvalidEvent:
        event = None
    error_class = _dead_letter_class(ex)
    error = f"{type(ex).__name__}: {ex}"
    letter = dead_letter.build(
        record,
        consumer_group=config.consumer_group,
        error_class=error_class,
        error=error,
        attempts=attempts,
        event_id=event.event_id if event is not None else None,
        failed_at=datetime.now(timezone.utc),
    )
    dlq_partition, dlq_offset = await dlq.produce(letter)
    events.emit(
        structlog.get_logger(),
        events.MESSAGE_DEAD_LETTERED,
        level="error",
        topic=record.topic,
        partition=record.partition,
        offset=record.offset,
        error_class=error_class,
        attempts=attempts,
        event_id=str(event.event_id) if event is not None else None,
        error=dead_letter.one_line(error),
        dlq_partition=dlq_partition,
        dlq_offset=dlq_offset,
        correlation_id=event.correlation_id if event is not None else None,
    )
    metrics.DEAD_LETTERS.labels(error_class=error_class).inc()
    try:
        await commits.commit(tp, record.offset)
    except OffsetCommitFailed as commit_failed:
        commits.failed(tp, record.offset, commit_failed)
        return False
    return True


def _processing_failed(log, record, ex: BaseException) -> None:
    events.emit(
        log,
        events.PROCESSING_FAILED,
        level="error",
        topic=record.topic,
        partition=record.partition,
        offset=record.offset,
        error=f"{type(ex).__name__}: {ex}",
        correlation_id=None,
    )


def _correlation_id(record) -> str | None:
    try:
        return classify(record).correlation_id
    except InvalidEvent:
        return None


def _wait_ms(now_ns: int, *deadlines: int | None) -> int:
    """getmany's wait: at most GETMANY_TIMEOUT_MS, shortened to the next deadline (a retry's resume
    or a pending recommit)."""
    upcoming = [d for d in deadlines if d is not None]
    if not upcoming:
        return GETMANY_TIMEOUT_MS
    return max(0, min(GETMANY_TIMEOUT_MS, (min(upcoming) - now_ns + 999_999) // 1_000_000))


def announce_start(log, config: Config) -> None:
    """worker_started; WARNING when a fault is armed (D-085), the processor outage is on (D-112) or balance
    invalidation is off (the benchmark's TTL-only mode, D-152). no_redis stays INFO."""
    invalidation = config.balance_invalidation_status
    warn = config.fault_armed or config.processor_outage or invalidation == INVALIDATION_OFF
    events.emit(
        log,
        events.WORKER_STARTED,
        level="warning" if warn else "info",
        consumer_group=config.consumer_group,
        fault_point=config.fault_point,
        processor_outage=config.processor_outage,
        reconcile_interval_ms=config.reconcile_interval_ms,
        balance_invalidation=invalidation,
        reconcile_lease="on" if config.reconcile_lease else "off",
        reconcile_lock_ttl_ms=config.reconcile_lock_ttl_ms,
        correlation_id=None,
    )


class _AssignmentLogger(ConsumerRebalanceListener):
    """partitions_assigned: the tests' readiness signal (D-090). A revoke forgets the revoked
    partitions' attempt counts, pending resumes (D-108) and pending commits (D-109)."""

    def __init__(self, state: RetryState | None = None, pending: PendingCommits | None = None) -> None:
        self._state = state
        self._pending = pending

    def on_partitions_revoked(self, revoked):
        if self._state is not None:
            self._state.revoked(revoked)
        if self._pending is not None:
            self._pending.revoked(revoked)

    def on_partitions_assigned(self, assigned):
        events.emit(
            structlog.get_logger(),
            events.PARTITIONS_ASSIGNED,
            partitions=sorted(tp.partition for tp in assigned),
            correlation_id=None,
        )


class _Resources(contextlib.AsyncExitStack):
    """What the worker has opened, released newest first when the block ends, under one shared deadline (D-179): each
    close gets the time left. A close that fails or runs out of time is logged, never raised: the exit code stands
    and the rest still run. With no time left, a close that doesn't have to wait still completes."""

    _deadline = None

    async def __aexit__(self, *exc):
        self._deadline = time.monotonic() + SHUTDOWN_DEADLINE_SECONDS
        return await super().__aexit__(*exc)

    def left(self) -> float:
        """Seconds until the deadline, while the resources are being released."""
        return max(0, self._deadline - time.monotonic())

    def add(self, name: str, close: Callable[[], Awaitable[None]]) -> None:
        self.push_async_callback(self._close, name, close)

    async def _close(self, name: str, close: Callable[[], Awaitable[None]]) -> None:
        task = asyncio.ensure_future(close())
        done, _ = await asyncio.wait({task}, timeout=self.left())
        if not done:
            task.cancel()
            _log.warning("%s not closed before the shutdown deadline", name)
        elif not task.cancelled() and task.exception() is not None:
            _log.warning("%s: close failed", name, exc_info=task.exception())


async def run(config: Config, stop: asyncio.Event, stop_reason: dict) -> int:
    """Startup order (D-113, D-114): the role check, then /metrics, then the reconciler (if
    RECONCILE_INTERVAL_MS is set), then the consumer. A worker that refuses its role opens no port; a
    port it can't bind is invalid configuration (exit 2). An unreachable DB at startup exits 1 (D-109).

    Every exit after the DB connection opens, an unexpected exception included, releases what exists by then
    (_Resources, D-179, BUG-020): the Kafka consumer, the DLQ producer, the reconciler, the Redis client, the
    metrics server, and the DB connection last. All of it comes before the consumer's worker_stopped."""
    log = structlog.get_logger()
    session = db.DbSession(config)
    try:
        await session.open()
    except db.WorkerRoleError as ex:
        events.emit(log, events.CONFIG_INVALID, level="error", error=str(ex), correlation_id=None)
        return EXIT_CONFIG
    except (OSError, asyncio.TimeoutError, asyncpg.PostgresError) as ex:
        reason = f"db_unavailable: {type(ex).__name__}: {ex}"
        events.emit(log, events.WORKER_STOPPED, level="error", reason=reason, correlation_id=None)
        return EXIT_PROCESSING_ERROR

    async with _Resources() as resources:
        resources.push_async_callback(lambda: session.close(resources.left()))

        # Balance invalidation (D-148, D-152): ESCROW's and PLATFORM_FEES' ids are read once, here, and only when
        # invalidation is active, so no DB call ever sits between a settle's commit and its offset commit. An
        # unreachable DB is db_unavailable (exit 1); a missing seeded account is a broken ledger: fatal (exit 1).
        system_ids = None
        if config.invalidates:
            try:
                system_ids = await settlement.system_account_ids(session.conn)
            except settlement.MissingAccount as ex:
                _startup_fatal(log, ex)
                return EXIT_PROCESSING_ERROR
            except (OSError, asyncio.TimeoutError, asyncpg.PostgresError) as ex:
                reason = f"db_unavailable: {type(ex).__name__}: {ex}"
                events.emit(log, events.WORKER_STOPPED, level="error", reason=reason, correlation_id=None)
                return EXIT_PROCESSING_ERROR

        # The reconciliation's configuration gauges (D-165): before the server serves, and only when reconciliation
        # is enabled, so absent() means "not enabled".
        if config.reconcile_interval_ms is not None:
            metrics.RECONCILE.configured(
                config.reconcile_interval_ms, config.reconcile_lock_ttl_ms if config.reconcile_lease else None
            )
        try:
            server = metrics.start(config.metrics_host, config.metrics_port)
        except metrics.MetricsBindError as ex:
            events.emit(log, events.CONFIG_INVALID, level="error", error=str(ex), correlation_id=None)
            return EXIT_CONFIG
        resources.push_async_callback(lambda: asyncio.to_thread(server.close, resources.left()))
        events.emit(log, events.METRICS_LISTENING, host=server.host, port=server.port, correlation_id=None)

        # One client for the process (D-137), created without connecting and closed on the way out.
        redis = redis_client.create(config.redis_url) if config.redis_url is not None else None
        if redis is not None:
            resources.add("Redis client", redis.aclose)
        invalidator = balance_cache.BalanceInvalidator(redis, *system_ids) if system_ids is not None else None
        # The reconciliation lease (D-144): only while a client exists and reconciliation is on.
        lease = reconcile_lease.Lease(redis, config.reconcile_lock_ttl_ms) if config.reconcile_lease else None
        reconciler = reconcile.Reconciler(config, lease=lease) if config.reconcile_interval_ms is not None else None
        if reconciler is not None:
            task = asyncio.create_task(reconciler.run_forever())
            resources.push_async_callback(lambda: reconciler.stop(task, resources.left()))
        code, reason = await _consume(config, stop, session, resources, reconciler, invalidator)
    events.emit(
        log,
        events.WORKER_STOPPED,
        level="error" if code else "info",
        reason=reason or stop_reason.get("why", "stopped"),
        correlation_id=None,
    )
    return code


def _startup_fatal(log, ex: BaseException) -> None:
    """A broken ledger at startup (a missing seeded system account, D-107): the existing fatal event shape,
    with no record, then worker_stopped."""
    events.emit(
        log,
        events.PROCESSING_FAILED,
        level="error",
        topic=None,
        partition=None,
        offset=None,
        error=f"{type(ex).__name__}: {ex}",
        correlation_id=None,
    )
    events.emit(log, events.WORKER_STOPPED, level="error", reason="processing_failed", correlation_id=None)


async def _consume(
    config: Config,
    stop: asyncio.Event,
    session: db.DbSession,
    resources: _Resources,
    reconciler: reconcile.Reconciler | None,
    invalidator: balance_cache.BalanceInvalidator | None,
) -> tuple[int, str | None]:
    """Runs the consumer until a stop request, a processing error or a role refusal (its own, or the
    reconciler's, D-114). Returns the exit code and the reason (None for a requested stop).
    The consumer and the producer go into resources, which the caller releases."""
    log = structlog.get_logger()
    # Dead letters (D-111): started after the metrics server and before the consumer.
    dlq = dlq_module.DlqProducer(
        bootstrap_servers=config.bootstrap_servers, topic=config.dlq_topic, timeout_ms=config.dlq_timeout_ms
    )
    resources.add("DLQ producer", dlq.stop)
    consumer = AIOKafkaConsumer(
        bootstrap_servers=config.bootstrap_servers,
        group_id=config.consumer_group,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        session_timeout_ms=config.session_timeout_ms,
        heartbeat_interval_ms=config.heartbeat_interval_ms,
        max_poll_interval_ms=config.max_poll_interval_ms,
    )
    # With auto-commit off, stop() commits nothing; it leaves the group so others take over fast.
    resources.add("Kafka consumer", consumer.stop)
    try:
        await dlq.start()
        await consumer.start()
    except KafkaError as ex:
        return EXIT_PROCESSING_ERROR, f"broker_unavailable: {ex}"

    code, reason = EXIT_STOPPED, None
    state = RetryState()
    rng = random.Random()
    commits = Commits(consumer, config, rng)
    paused_for_commit = False
    consumer.subscribe([config.topic], listener=_AssignmentLogger(state, commits.pending))
    logging_setup.warn_if_version_unknown(log)
    announce_start(log, config)
    while not stop.is_set() and reason is None:
        if reconciler is not None and reconciler.refusal is not None:
            # The reconciler's connection was refused the role: configuration, as on ours (D-109).
            code, reason = EXIT_CONFIG, "config_invalid"
            break
        now = time.monotonic_ns()
        if commits.pending:
            await commits.recommit_due(now)
        if commits.pending:
            # A commit is pending (D-109): no new records until it lands, but keep polling,
            # paused, so the member stays in the group (getmany is what max.poll.interval counts).
            assigned = consumer.assignment()
            if assigned:
                consumer.pause(*assigned)
            paused_for_commit = True
        else:
            if paused_for_commit:
                in_backoff = state.scheduled()
                resumable = [tp for tp in consumer.assignment() if tp not in in_backoff]
                if resumable:
                    consumer.resume(*resumable)
                paused_for_commit = False
            due = state.due(now)
            if due:
                assigned = consumer.assignment()
                resumable = [tp for tp in due if tp in assigned]
                if resumable:
                    consumer.resume(*resumable)
        wait = _wait_ms(now, commits.pending.next_due_ns(), None if commits.pending else state.next_due_ns())
        batches = await consumer.getmany(timeout_ms=wait)
        for tp, records in batches.items():
            for record in records:
                if stop.is_set():
                    break
                _escape_run(config, record)
                result = await _step(
                    record, tp, session=session, consumer=consumer, config=config, state=state, commits=commits,
                    dlq=dlq, rng=rng, invalidator=invalidator,
                )
                if result is Step.FATAL:
                    code, reason = EXIT_PROCESSING_ERROR, "processing_failed"
                    break
                if result is Step.REFUSED:
                    code, reason = EXIT_CONFIG, "config_invalid"
                    break
                if result is Step.RETRY:
                    # The partition's other fetched records are dropped; they come again later.
                    break
            if reason is not None or stop.is_set():
                break
    return code, reason
