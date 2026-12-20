"""settlement.lock_accounts's timer (D-163) and the outcome sets (D-182), on a fresh registry.

The clock is scripted and the connection is a stand-in that only answers the lock statement: what is under test is
which interval reaches settlement_lock_wait_seconds and under which labels. The statement itself runs against real
Postgres in tests/integration/test_settlement.py and tests/failure_modes/test_worker_histograms.py.

Red evidence (D-051): feeding the histogram the floored lock_wait_ms instead of the nanoseconds makes the first test
fail (sum 0.0, not 0.0004).
"""

import asyncio

import asyncpg
import pytest
from prometheus_client import CollectorRegistry, generate_latest

from settlement_worker import events, metrics, settlement
from support.exposition import parse, value

ROWS = [{"id": 1, "balance": 0}, {"id": 2, "balance": 0}]


class LockStatement:
    """Answers the one lock statement with rows, or raises."""

    def __init__(self, *, rows=None, raises: BaseException | None = None) -> None:
        self._rows = rows if rows is not None else ROWS
        self._raises = raises
        self.calls = []

    async def fetch(self, query, *args):
        self.calls.append((query, args))
        if self._raises is not None:
            raise self._raises
        return self._rows


def _clock(*readings: int):
    it = iter(readings)
    return lambda: next(it)


def _lock(conn, operation, *, clock, histograms):
    return asyncio.run(settlement.lock_accounts(conn, operation, [1, 2], clock=clock, histograms=histograms))


def _fresh():
    registry = CollectorRegistry()
    return registry, metrics.WorkerHistograms(registry)


def _samples(registry):
    return parse(generate_latest(registry).decode("utf-8"))


def test_a_400_microsecond_wait_is_recorded_in_nanoseconds_not_floored_milliseconds():
    registry, histograms = _fresh()
    conn = LockStatement()

    rows, lock_wait_ms = _lock(conn, metrics.SETTLE, clock=_clock(1_000_000, 1_400_000), histograms=histograms)

    assert rows == ROWS and lock_wait_ms == 0
    assert conn.calls == [(settlement._LOCK_ACCOUNTS, ([1, 2],))]
    samples = _samples(registry)
    labels = {"operation": "settle", "outcome": "acquired"}
    assert str(value(samples, "settlement_lock_wait_seconds_sum", **labels)) == "0.0004"
    assert value(samples, "settlement_lock_wait_seconds_count", **labels) == 1
    assert value(samples, "settlement_lock_wait_seconds_bucket", le="0.001", **labels) == 1
    for operation in metrics.LOCK_OPERATIONS:
        for outcome in metrics.LOCK_OUTCOMES:
            if (operation, outcome) != ("settle", "acquired"):
                assert value(samples, "settlement_lock_wait_seconds_count", operation=operation, outcome=outcome) == 0


def test_lock_wait_ms_is_the_floor_of_the_same_interval():
    _, histograms = _fresh()
    _, lock_wait_ms = _lock(LockStatement(), metrics.RELEASE, clock=_clock(0, 2_999_999), histograms=histograms)
    assert lock_wait_ms == 2


def test_fewer_rows_are_still_acquired():
    registry, histograms = _fresh()
    _lock(LockStatement(rows=ROWS[:1]), metrics.RELEASE, clock=_clock(0, 5_000_000), histograms=histograms)
    samples = _samples(registry)
    assert str(value(samples, "settlement_lock_wait_seconds_sum", operation="release", outcome="acquired")) == "0.005"


def test_a_55p03_is_recorded_as_timeout_and_reraised():
    registry, histograms = _fresh()
    timeout = asyncpg.exceptions.LockNotAvailableError("canceling statement due to lock timeout")
    assert timeout.sqlstate == "55P03"

    with pytest.raises(asyncpg.exceptions.LockNotAvailableError):
        _lock(LockStatement(raises=timeout), metrics.SETTLE, clock=_clock(0, 300_000_000), histograms=histograms)

    samples = _samples(registry)
    assert str(value(samples, "settlement_lock_wait_seconds_sum", operation="settle", outcome="timeout")) == "0.3"
    assert value(samples, "settlement_lock_wait_seconds_count", operation="settle", outcome="timeout") == 1
    assert value(samples, "settlement_lock_wait_seconds_count", operation="settle", outcome="acquired") == 0


@pytest.mark.parametrize(
    "failure",
    [
        asyncpg.exceptions.DeadlockDetectedError("deadlock detected"),
        asyncpg.exceptions.QueryCanceledError("canceling statement due to statement timeout"),
        OSError("connection reset"),
    ],
    ids=["40P01", "57014", "OSError"],
)
def test_any_other_failure_is_not_recorded(failure):
    registry, histograms = _fresh()
    with pytest.raises(type(failure)):
        _lock(LockStatement(raises=failure), metrics.SETTLE, clock=_clock(0, 1_000_000), histograms=histograms)
    samples = _samples(registry)
    for operation in metrics.LOCK_OPERATIONS:
        for outcome in metrics.LOCK_OUTCOMES:
            assert value(samples, "settlement_lock_wait_seconds_count", operation=operation, outcome=outcome) == 0


def test_settlement_outcomes_are_record_outcomes_and_terminal_ones_are_named_alike():
    handled = {o.value for o in settlement.Outcome}
    assert handled <= set(events.RECORD_OUTCOMES)
    assert len(set(events.RECORD_OUTCOMES)) == len(events.RECORD_OUTCOMES) == 8
    assert set(metrics.TERMINAL_OUTCOMES) == {settlement.Outcome.SETTLED.value, settlement.Outcome.RELEASED.value}


def test_an_integer_microsecond_interval_is_observed_exactly():
    registry, histograms = _fresh()
    histograms.reached_terminal("settled", 1_234_567)
    samples = _samples(registry)
    assert str(value(samples, "settlement_authorize_to_terminal_seconds_sum", outcome="settled")) == "1.234567"
    assert value(samples, "settlement_authorize_to_terminal_seconds_bucket", le="2.5", outcome="settled") == 1
    assert value(samples, "settlement_authorize_to_terminal_seconds_bucket", le="1.0", outcome="settled") == 0
