"""The worker's histograms (D-162, D-163, D-182), read from real worker processes' /metrics, on this module's own
failure_modes stack (D-123). Every case starts its own consumer group at the topic's end offsets and its own worker
process, so every series starts at 0 (tests/integration/test_metrics_endpoint.py proves that at startup) and the cases
assert the values of one scrape after the work. A scrape "before" would race with the worker: it can start processing
before the test has read metrics_listening.

(a) Contended settle: the test holds ESCROW FOR UPDATE as settlement_worker (current_user asserted), sees the settle
    blocked on its backend (pg_blocking_pids, D-052), holds 300 ms more and commits. settle/acquired +1 with
    sum >= 0.3 s, le="0.25" unchanged, le="5.0" +1; nothing under any other label.
(b) Lock timeout: WORKER_LOCK_TIMEOUT_MS=300 and the same holder until two retry_scheduled with 55P03. settle/timeout
    counts exactly those retries (sum >= 0.3 s each), then acquired +1 once the holder lets go; record duration counts
    the same retries as retried and one settled.
(c) Authorize -> terminal: a payment that settles and one that is released (cents 13) each add one observation under
    their outcome, between the time the test held the worker off (read on the DB clock just before the worker
    starts, >= 1 s) and the same reading after the terminal event. Then a redelivery (duplicate_skipped), an event
    with a new event_id for the settled payment (payment_not_authorized) and the worker's own payment.settled
    (own_event) add nothing to it. Record duration: exactly one attempt for each of the five outcomes.
(d) A not-JSON record: one dead_lettered attempt, no authorize -> terminal observation.
(e) FAIL_OFFSET_COMMIT: one offset_commit_failed attempt (the two recommits aren't attempts, D-107), and the settle's
    authorize -> terminal observation still counts once.

Red evidence (D-051): observing authorize -> terminal on duplicate_skipped as well makes (c) fail.
"""

import time
import uuid
from decimal import Decimal

from support.exposition import scrape, series, value
from support.failure_kit import (
    EscrowHolder,
    app,
    committed,
    fresh_group,
    funded_pair,
    status,
    wait,
    wait_idle,
    worker,
)
from support.outbox_events import with_changes

from settlement_worker import events

LOCK = "settlement_lock_wait_seconds"
TERMINAL = "settlement_authorize_to_terminal_seconds"
RECORD = "settlement_record_duration_seconds"
LOCK_LABELS = [{"operation": o, "outcome": r} for o in ("settle", "release") for r in ("acquired", "timeout")]
HOLD_S = 0.3
HELD_OFF_US = 1_000_000
NOT_JSON = b"\xff not json"


def _authorized_us_ago(fm, payment) -> int:
    """clock_timestamp() - payments.created_at in integer microseconds, the worker's own expression (D-182)."""
    [row] = app(
        fm,
        "SELECT (extract(epoch from clock_timestamp() - created_at) * 1000000)::bigint AS us FROM payments WHERE id = $1",
        payment,
    )
    return row["us"]


def _seconds(us: int) -> Decimal:
    return Decimal(us) / 1_000_000


def _record_outcomes(samples) -> dict[str, Decimal]:
    """Attempts per outcome since the worker started, only the outcomes that have any."""
    counts = {dict(labels)["outcome"]: n for labels, n in series(samples, f"{RECORD}_count").items()}
    assert set(counts) == set(events.RECORD_OUTCOMES), counts
    return {outcome: n for outcome, n in counts.items() if n}


def _lock_counts(samples) -> dict[tuple[str, str], Decimal]:
    counts = {(ls["operation"], ls["outcome"]): value(samples, f"{LOCK}_count", **ls) for ls in LOCK_LABELS}
    return {labels: n for labels, n in counts.items() if n}


def _terminal_counts(samples) -> dict[str, Decimal]:
    counts = {o: value(samples, f"{TERMINAL}_count", outcome=o) for o in ("settled", "released")}
    return {outcome: n for outcome, n in counts.items() if n}


# (a)
def test_a_contended_settle_records_its_wait_as_acquired(fm):
    group = fresh_group(fm, "hist-lock-contended")
    customer, merchant = funded_pair(fm)
    payment = fm.api.authorize(customer, merchant, "10.00")
    fm.publish(payment)

    with EscrowHolder(fm, as_worker=True) as holder:
        assert holder.current_user == "settlement_worker"
        with worker(fm, group, WORKER_LOCK_TIMEOUT_MS=5000) as w:
            port = w.metrics_port()
            wait(w, holder.blocked, 60, "the settle blocked on the holder's backend")
            time.sleep(HOLD_S)
            holder.release()
            settled = w.wait_for("payment_settled", payment_id=str(payment))
            samples = scrape(port)
            assert w.stop() == 0, w.diagnostics()

    acquired = {"operation": "settle", "outcome": "acquired"}
    assert _lock_counts(samples) == {("settle", "acquired"): 1}
    assert value(samples, f"{LOCK}_sum", **acquired) >= Decimal("0.3")
    assert value(samples, f"{LOCK}_bucket", le="0.25", **acquired) == 0
    assert value(samples, f"{LOCK}_bucket", le="5.0", **acquired) == 1
    assert settled["lock_wait_ms"] >= 300, settled
    assert _record_outcomes(samples) == {"settled": 1}
    assert _terminal_counts(samples) == {"settled": 1}
    assert w.events("retry_scheduled") == []
    assert status(fm, payment) == "SETTLED"


# (b)
def test_a_lock_timeout_records_each_timed_out_wait(fm):
    group = fresh_group(fm, "hist-lock-timeout")
    customer, merchant = funded_pair(fm)
    payment = fm.api.authorize(customer, merchant, "10.00")
    fm.publish(payment)
    partition, offset = fm.position(payment)
    mine = {"partition": partition, "offset": offset}

    with EscrowHolder(fm, as_worker=True) as holder:
        assert holder.current_user == "settlement_worker"
        with worker(fm, group, WORKER_LOCK_TIMEOUT_MS=300) as w:
            port = w.metrics_port()
            wait(w, lambda: len(w.events("retry_scheduled", **mine)) >= 2, 60, "two retries of P")
            holder.release()
            w.wait_for("payment_settled", payment_id=str(payment))
            samples = scrape(port)
            assert w.stop() == 0, w.diagnostics()

    retries = w.events("retry_scheduled", **mine)
    assert retries and all(r["sqlstate"] == "55P03" for r in retries), retries
    n = len(retries)
    timeout = {"operation": "settle", "outcome": "timeout"}
    assert _lock_counts(samples) == {("settle", "timeout"): n, ("settle", "acquired"): 1}
    assert value(samples, f"{LOCK}_sum", **timeout) >= Decimal("0.3") * n
    assert _record_outcomes(samples) == {"retried": n, "settled": 1}
    assert _terminal_counts(samples) == {"settled": 1}
    assert value(samples, "settlement_retries_total", error_class="Transient", sqlstate="55P03") == n


# (c)
def test_authorize_to_terminal_is_observed_once_per_payment(fm):
    group = fresh_group(fm, "hist-terminal")
    customer, merchant = funded_pair(fm)
    settle = fm.api.authorize(customer, merchant, "10.00")
    release = fm.api.authorize(customer, merchant, "10.13")  # cents 13: declined (D-073)
    [(_, raw)] = fm.read_events(settle)
    fm.publish(settle, release)

    # The worker is held off by not running: each payment waits at least HELD_OFF_US after its authorize.
    deadline = time.monotonic() + 30
    while min(_authorized_us_ago(fm, p) for p in (settle, release)) < HELD_OFF_US:
        assert time.monotonic() < deadline, "the DB clock did not advance 1 s"
        time.sleep(0.05)
    held_off = {p: _authorized_us_ago(fm, p) for p in (settle, release)}

    with worker(fm, group) as w:
        port = w.metrics_port()
        w.wait_for("payment_settled", payment_id=str(settle))
        w.wait_for("payment_released", payment_id=str(release))
        upper = {p: _authorized_us_ago(fm, p) for p in (settle, release)}
        terminal = scrape(port)

        fm.publish(settle)  # the same event again: duplicate_skipped
        w.wait_for("duplicate_skipped", payment_id=str(settle))
        fm.produce([(settle, with_changes(raw, event_id=str(uuid.uuid4())))])  # a new event_id: not authorized
        w.wait_for("payment_not_authorized", payment_id=str(settle))
        fm.produce([(settle, with_changes(raw, event_id=str(uuid.uuid4()), event_type="payment.settled"))])
        wait_idle(fm, w, group)  # the own event leaves no log line; lag 0 means it was committed
        after = scrape(port)
        assert w.stop() == 0, w.diagnostics()

    assert _terminal_counts(terminal) == {"settled": 1, "released": 1}
    for payment, outcome in ((settle, "settled"), (release, "released")):
        observed = value(terminal, f"{TERMINAL}_sum", outcome=outcome)
        assert _seconds(held_off[payment]) <= observed <= _seconds(upper[payment]), (outcome, held_off, observed, upper)
    assert _terminal_counts(after) == _terminal_counts(terminal), "duplicate_skipped, payment_not_authorized, own_event"
    assert series(after, f"{TERMINAL}_sum") == series(terminal, f"{TERMINAL}_sum")
    assert _record_outcomes(after) == {
        "settled": 1,
        "released": 1,
        "duplicate_skipped": 1,
        "payment_not_authorized": 1,
        "own_event": 1,
    }
    assert _lock_counts(after) == {("settle", "acquired"): 1, ("release", "acquired"): 1}
    assert w.events("retry_scheduled") == [] and w.events("message_dead_lettered") == []


# (d)
def test_a_dead_lettered_record_is_one_dead_lettered_attempt(fm):
    group = fresh_group(fm, "hist-dead-letter")
    with worker(fm, group) as w:
        port = w.metrics_port()
        wait_idle(fm, w, group)
        fm.produce([(uuid.uuid4(), NOT_JSON)])
        w.wait_for("message_dead_lettered")
        wait_idle(fm, w, group)
        samples = scrape(port)
        assert w.stop() == 0, w.diagnostics()

    assert _record_outcomes(samples) == {"dead_lettered": 1}
    assert _terminal_counts(samples) == {}
    assert _lock_counts(samples) == {}


# (e)
def test_a_failed_offset_commit_is_one_offset_commit_failed_attempt(fm):
    group = fresh_group(fm, "hist-commit-fail")
    customer, merchant = funded_pair(fm)
    payment = fm.api.authorize(customer, merchant, "10.00")
    fm.publish(payment)
    partition, offset = fm.position(payment)

    with worker(fm, group, FAULT_POINT="FAIL_OFFSET_COMMIT", FAULT_PAYMENT_ID=payment) as w:
        port = w.metrics_port()
        wait(w, lambda: (committed(fm, group, partition) or 0) > offset, 60, "P's offset committed")
        samples = scrape(port)
        assert w.stop() == 0, w.diagnostics()

    assert len(w.events("offset_commit_failed", partition=partition, offset=offset)) == 2, w.diagnostics()
    assert _record_outcomes(samples) == {"offset_commit_failed": 1}
    assert _terminal_counts(samples) == {"settled": 1}
    assert _lock_counts(samples) == {("settle", "acquired"): 1}
