"""The reconciler's gauges (D-165) on real worker processes, read from the real /metrics (port 0) and the
reconciliation_completed lines.

One worker reconciles every second (RECONCILE_INTERVAL_MS=1000, no REDIS_URL) on this module's own stack (rs, relay
off). Payments are authorized through the API. One leaves AUTHORIZED through the real settle path: its
payment.authorized is built from its outbox row (D-097, D-103) and produced keyed by its payment id with the
correlation_id header, as the relay sends it, and the worker settles it. Every case waits for the first
reconciliation_completed whose as_of is later than a DB clock read taken after the change (D-117): never a fixed
sleep. Ages are checked against that run's as_of, not the test's clock; a scrape may reflect a later run, so the gauge
is held to a lower bound.

The cases run in order on the one stack:
  oldest     O then N authorized: the run names O, and the gauge is at least as_of - O.created_at.
  moved out  O settled: the next run names N, with no escrow drift.
  none       N settled too: oldest_authorized_created_at is null and the gauge is 0.
  config     ledger_reconciliation_interval_seconds = 1 and ledger_reconciliation_lease_ttl_seconds = 0 (no Redis).
  disabled   a worker without RECONCILE_INTERVAL_MS exposes neither configuration gauge; the age gauge is there at 0.

Red evidence (D-051, D-183): the gauge not reset to 0 when none is AUTHORIZED -> none fails; MIN(created_at) over all
payments instead of AUTHORIZED ones -> moved out fails; configuration gauges created with reconciliation disabled ->
disabled fails.
"""

import asyncio
import json
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal

import pytest
from aiokafka import AIOKafkaProducer

from support import exposition, outbox_events, stack
from support.failure_kit import fresh_group, worker

RUN_TIMEOUT_S = 30
SETTLE_TIMEOUT_S = 60
AGE = "ledger_oldest_authorized_payment_age_seconds"
INTERVAL = "ledger_reconciliation_interval_seconds"
LEASE_TTL = "ledger_reconciliation_lease_ttl_seconds"
MICROSECOND = Decimal("0.000001")


def run(coro):
    return asyncio.run(coro)


def _d097(moment: datetime) -> str:
    """D-097: UTC, exactly six fractional digits, Z."""
    return moment.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _seconds(earlier: datetime, later: datetime) -> Decimal:
    delta = later - earlier
    return Decimal((delta.days * 86_400 + delta.seconds) * 1_000_000 + delta.microseconds) * MICROSECOND


async def _app(rs, query: str, *args):
    conn = await rs.app_db.connect()
    try:
        return await conn.fetchval(query, *args)
    finally:
        await conn.close()


def _clock(rs) -> datetime:
    return run(_app(rs, "SELECT clock_timestamp()"))


def _created_at(rs, payment_id) -> datetime:
    return run(_app(rs, "SELECT created_at FROM payments WHERE id = $1", payment_id))


def _status(rs, payment_id) -> str:
    return run(_app(rs, "SELECT status FROM payments WHERE id = $1", payment_id))


async def _publish_async(rs, payment_id) -> None:
    """The payment.authorized from its outbox row, produced as the relay produces it (D-097, D-103)."""
    conn = await rs.app_db.connect()  # the outbox is readable by ledger_api_app only (D-077)
    try:
        value = await outbox_events.authorized_event(conn, payment_id)
    finally:
        await conn.close()
    correlation_id = json.loads(value)["correlation_id"]
    headers = [("correlation_id", correlation_id.encode("utf-8"))] if correlation_id is not None else None
    producer = AIOKafkaProducer(bootstrap_servers=rs.kafka.bootstrap_servers, acks="all", enable_idempotence=True)
    await producer.start()
    try:
        await producer.send_and_wait(stack.TOPIC, value, key=str(payment_id).encode(), headers=headers)
    finally:
        await producer.stop()


def _settle(rs, w, payment_id) -> datetime:
    """Publishes the payment's event, waits for the worker's payment_settled, checks SETTLED; returns the DB clock
    read after that, so a run whose as_of is later saw the settle."""
    run(_publish_async(rs, payment_id))
    w.wait_for("payment_settled", timeout=SETTLE_TIMEOUT_S, payment_id=str(payment_id))
    assert _status(rs, payment_id) == "SETTLED"
    return _clock(rs)


def _run_after(w, t_after: datetime) -> dict:
    """The first reconciliation_completed whose as_of is later than t_after."""
    deadline = time.monotonic() + RUN_TIMEOUT_S
    while time.monotonic() < deadline:
        for completed in w.events("reconciliation_completed"):
            if datetime.fromisoformat(completed["as_of"]) > t_after:
                return completed
        assert w.process.poll() is None, w.diagnostics()
        time.sleep(0.1)
    raise AssertionError(f"no reconciliation_completed with as_of > {t_after} within {RUN_TIMEOUT_S} s:\n{w.diagnostics()}")


def _no_failures(w) -> None:
    assert w.events("reconciliation_failed") == [], w.diagnostics()
    assert w.events("processing_failed") == [], w.diagnostics()


@dataclass
class Scene:
    worker: object
    older: uuid.UUID  # O
    newer: uuid.UUID  # N
    saved: dict = field(default_factory=dict)


@pytest.fixture(scope="module")
def scene(rs):
    customer = rs.api.create_account("CUSTOMER")
    merchant = rs.api.create_account("MERCHANT")
    rs.api.deposit(customer, "100.00")
    group = fresh_group(rs, "reconciliation-gauges")
    with worker(rs, group, RECONCILE_INTERVAL_MS=1000) as w:
        older = rs.api.authorize(customer, merchant, "10.00")
        time.sleep(1.5)  # so O's and N's ages differ by more than a run's jitter
        newer = rs.api.authorize(customer, merchant, "10.00")
        yield Scene(w, older, newer)
        assert w.stop() == 0, w.diagnostics()
    _no_failures(w)


def test_oldest_the_run_names_the_older_payment(rs, scene):
    w = scene.worker
    older_created = _created_at(rs, scene.older)
    seen = _run_after(w, _clock(rs))

    assert seen["oldest_authorized_created_at"] == _d097(older_created), (seen, older_created)
    lower = _seconds(older_created, datetime.fromisoformat(seen["as_of"]))
    assert lower > 1, "O was authorized at least 1.5 s before N"
    age = exposition.value(exposition.scrape(w.metrics_port()), AGE)
    assert age >= lower - MICROSECOND, (age, lower)
    _no_failures(w)


def test_moved_out_the_next_run_names_the_newer_payment(rs, scene):
    w = scene.worker
    newer_created = _created_at(rs, scene.newer)
    seen = _run_after(w, _settle(rs, w, scene.older))

    assert seen["oldest_authorized_created_at"] == _d097(newer_created), (seen, newer_created)
    assert seen["escrow_drift"] == "0.0000", "a real settle leaves no escrow drift"
    assert seen["drifted_accounts"] == 0
    lower = _seconds(newer_created, datetime.fromisoformat(seen["as_of"]))
    age = exposition.value(exposition.scrape(w.metrics_port()), AGE)
    assert age >= lower - MICROSECOND, (age, lower)
    _no_failures(w)


def test_none_authorized_is_null_and_a_gauge_of_zero(rs, scene):
    w = scene.worker
    seen = _run_after(w, _settle(rs, w, scene.newer))

    assert seen["oldest_authorized_created_at"] is None, seen
    assert seen["escrow_drift"] == "0.0000"
    assert exposition.value(exposition.scrape(w.metrics_port()), AGE) == 0
    _no_failures(w)


def test_config_gauges_equal_the_environment_without_a_lease(rs, scene):
    w = scene.worker
    started = w.wait_for("worker_started")
    assert (started["reconcile_interval_ms"], started["reconcile_lease"]) == (1000, "off")
    samples = exposition.scrape(w.metrics_port())
    assert exposition.value(samples, INTERVAL) == 1
    assert exposition.value(samples, LEASE_TTL) == 0, "no REDIS_URL: the lease is off"


def test_disabled_a_worker_without_an_interval_exposes_neither_config_gauge(rs):
    group = fresh_group(rs, "reconciliation-gauges-disabled")
    with worker(rs, group) as w:
        started = w.wait_for("worker_started")
        assert started["reconcile_interval_ms"] is None
        samples = exposition.scrape(w.metrics_port())
        names = {name for name, _labels in samples}
        assert INTERVAL not in names and LEASE_TTL not in names, sorted(n for n in names if n.startswith("ledger_"))
        assert exposition.value(samples, AGE) == 0, "the age gauge exists at 0, like D-116's (D-165)"
        assert w.events("reconciliation_completed") == []
        assert w.stop() == 0, w.diagnostics()
