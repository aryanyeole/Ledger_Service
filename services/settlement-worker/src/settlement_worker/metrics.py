"""The worker's /metrics endpoint (D-113).

prometheus_client's own HTTP server, on its default registry, in a daemon thread. Application
metrics are module-level collectors on that registry: RETRIES (D-108), DEAD_LETTERS (D-111),
RECONCILE (D-116, D-165), BALANCE_INVALIDATIONS (D-152), HISTOGRAMS (D-162, D-163, D-182). The host and port reported are
the ones the server actually bound (server_address), so port 0 works. Any OSError while binding, an unresolvable host
included, is a MetricsBindError: the worker treats it as invalid configuration (exit 2).

Histograms (D-162, D-182): classic buckets whose bounds are decimal strings, which prometheus_client converts itself;
observations are integer nanoseconds or microseconds divided by an integer. So no float literal or float( call is
needed (D-093), and no money value is ever observed. Every label combination exists from startup.

A failed request is logged, not printed to stderr as the standard library's server would (D-178): a client
that disconnected at debug, anything else at warning with its stack trace. Only this server instance is
changed.
"""

import logging
import sys
import threading
from collections.abc import Mapping
from dataclasses import dataclass
from decimal import Decimal
from wsgiref.simple_server import WSGIServer

from prometheus_client import REGISTRY, CollectorRegistry, Counter, Gauge, Histogram, start_http_server

from settlement_worker import events, logging_setup

# Exposed as settlement_retries_total; sqlstate is "" when the failure has none.
RETRIES = Counter("settlement_retries", "Records scheduled for a retry in place (D-108)", ["error_class", "sqlstate"])
# Exposed as settlement_dead_letters_total (D-111).
DEAD_LETTERS = Counter("settlement_dead_letters", "Records dead-lettered to the DLQ topic (D-111)", ["error_class"])
# Exposed as settlement_balance_invalidations_total; result is sent or failed (D-142, D-152).
BALANCE_INVALIDATIONS = Counter(
    "settlement_balance_invalidations", "Balance invalidations after a committed settle (D-148)", ["result"]
)


class ReconcileMetrics:
    """The reconciliation's collectors (D-116), on an injectable registry so a test can use a fresh
    one. Values are Decimal; prometheus_client converts them, so worker code never calls float(
    (D-093). ledger_drift_amount{account_id} exists only for accounts that have drifted in this
    process, and goes to 0, never away, once they reconcile."""

    def __init__(self, registry: CollectorRegistry = REGISTRY) -> None:
        self.drift_amount = Gauge(
            "ledger_drift_amount", "balance - SUM(entries) of an account that has drifted", ["account_id"],
            registry=registry,
        )
        self.drift_accounts = Gauge("ledger_drift_accounts", "Accounts drifted in the last run", registry=registry)
        self.global_sum = Gauge("ledger_entries_global_sum", "SUM(entries.amount) in the last run", registry=registry)
        self.escrow_drift = Gauge(
            "ledger_escrow_drift_amount", "ESCROW's SUM(entries) - sum of AUTHORIZED amounts", registry=registry
        )
        # Exposed as ledger_reconciliation_runs_total.
        self.runs = Counter("ledger_reconciliation_runs", "Reconciliation runs by result", ["result"], registry=registry)
        self.last_completed = Gauge(
            "ledger_reconciliation_last_completed_timestamp_seconds", "When the last run completed", registry=registry
        )
        # D-165: like the gauges above, it exists (at 0) on a worker with reconciliation off.
        self.oldest_authorized_age = Gauge(
            "ledger_oldest_authorized_payment_age_seconds",
            "as_of - the oldest AUTHORIZED payment's created_at, on the DB clock; 0 when none (D-165)",
            registry=registry,
        )
        self._registry = registry
        self._series: set[int] = set()

    def configured(self, interval_ms: int, lease_ttl_ms: int | None) -> None:
        """The reconciliation's configuration as gauges (D-165). Called once, at startup, before the metrics server
        starts, and only when reconciliation is enabled: an unlabelled gauge is exported from the moment it's
        registered, so on a worker with reconciliation off neither exists and absent() means "not enabled".
        lease_ttl_ms is None when the lease is off (no REDIS_URL, D-144): 0."""
        Gauge(
            "ledger_reconciliation_interval_seconds", "RECONCILE_INTERVAL_MS, in seconds (D-165)",
            registry=self._registry,
        ).set(interval_ms / MILLIS_PER_SECOND)
        Gauge(
            "ledger_reconciliation_lease_ttl_seconds",
            "RECONCILE_LOCK_TTL_MS in seconds while the lease is active, else 0 (D-144, D-165)",
            registry=self._registry,
        ).set(lease_ttl_ms / MILLIS_PER_SECOND if lease_ttl_ms is not None else 0)

    def completed(
        self,
        drifts: Mapping[int, Decimal],
        global_sum: Decimal,
        escrow_drift: Decimal,
        result: str,
        oldest_authorized_age_us: int | None,
    ) -> None:
        """A completed run: drifts maps each drifted account to balance - SUM(entries); oldest_authorized_age_us is
        None when no payment is AUTHORIZED (the gauge is then 0)."""
        for account_id, drift in drifts.items():
            self.drift_amount.labels(account_id=str(account_id)).set(drift)
            self._series.add(account_id)
        for account_id in self._series - drifts.keys():
            self.drift_amount.labels(account_id=str(account_id)).set(0)
        self.drift_accounts.set(len(drifts))
        self.global_sum.set(global_sum)
        self.escrow_drift.set(escrow_drift)
        if oldest_authorized_age_us is not None:
            # SNAPSHOT_SQL already clamps at 0 (D-165); clamped here too, so a negative value never becomes a gauge.
            self.oldest_authorized_age.set(max(0, oldest_authorized_age_us) / MICROS_PER_SECOND)
        else:
            self.oldest_authorized_age.set(0)
        self.runs.labels(result=result).inc()
        self.last_completed.set_to_current_time()

    def failed(self) -> None:
        self.runs.labels(result="error").inc()

    def skipped(self) -> None:
        """A tick skipped because another instance holds the lease (D-144, D-116 amended); every gauge keeps its
        value (D-165)."""
        self.runs.labels(result="skipped").inc()


MILLIS_PER_SECOND = 1_000
MICROS_PER_SECOND = 1_000_000

RECONCILE = ReconcileMetrics()

# D-162's bounds, in seconds. The lock-wait list is the same as ledger-api's ledger.db.lock.wait (D-163).
LOCK_WAIT_BUCKETS = ("0.001", "0.0025", "0.005", "0.01", "0.025", "0.05", "0.1", "0.25", "0.5", "1", "2.5", "5")
RECORD_DURATION_BUCKETS = ("0.005", "0.01", "0.025", "0.05", "0.1", "0.25", "0.5", "1", "2.5", "5", "10", "30")
AUTHORIZE_TO_TERMINAL_BUCKETS = ("0.5", "1", "2.5", "5", "10", "30", "60", "120", "300", "600", "1800")

# settlement_lock_wait_seconds labels (D-163): settle for an approved payment, release for a declined one.
SETTLE = "settle"
RELEASE = "release"
ACQUIRED = "acquired"
TIMEOUT = "timeout"
LOCK_OPERATIONS = (SETTLE, RELEASE)
LOCK_OUTCOMES = (ACQUIRED, TIMEOUT)
# settlement_authorize_to_terminal_seconds outcomes (D-182).
TERMINAL_OUTCOMES = ("settled", "released")

NANOS_PER_SECOND = 1_000_000_000


class WorkerHistograms:
    """The worker's histograms and its build_info gauge, on an injectable registry so a unit test can use a fresh one.

    lock_wait (D-163): the ascending FOR UPDATE of a settle or release, acquired or timed out (55P03).
    authorize_to_terminal (D-182): once per payment, after the commit of its terminal transition.
    record_duration (D-182): once per processing attempt, outcome in events.RECORD_OUTCOMES."""

    def __init__(self, registry: CollectorRegistry = REGISTRY) -> None:
        self.lock_wait = Histogram(
            "settlement_lock_wait_seconds", "The ascending FOR UPDATE that takes a posting's account locks (D-163)",
            ["operation", "outcome"], buckets=LOCK_WAIT_BUCKETS, registry=registry,
        )
        for operation in LOCK_OPERATIONS:
            for outcome in LOCK_OUTCOMES:
                self.lock_wait.labels(operation=operation, outcome=outcome)
        self.authorize_to_terminal = Histogram(
            "settlement_authorize_to_terminal_seconds",
            "payments.created_at to the committed terminal transition, on the DB clock (D-182)",
            ["outcome"], buckets=AUTHORIZE_TO_TERMINAL_BUCKETS, registry=registry,
        )
        for outcome in TERMINAL_OUTCOMES:
            self.authorize_to_terminal.labels(outcome=outcome)
        self.record_duration = Histogram(
            "settlement_record_duration_seconds", "One processing attempt of a consumed record (D-182)",
            ["outcome"], buckets=RECORD_DURATION_BUCKETS, registry=registry,
        )
        for outcome in events.RECORD_OUTCOMES:
            self.record_duration.labels(outcome=outcome)
        self.build_info = Gauge("settlement_worker_build_info", "Always 1; version is GIT_SHA (D-159, D-161)",
                                ["version"], registry=registry)

    def lock_waited(self, operation: str, outcome: str, nanos: int) -> None:
        self.lock_wait.labels(operation=operation, outcome=outcome).observe(nanos / NANOS_PER_SECOND)

    def reached_terminal(self, outcome: str, micros: int) -> None:
        self.authorize_to_terminal.labels(outcome=outcome).observe(micros / MICROS_PER_SECOND)

    def record_processed(self, outcome: str, nanos: int) -> None:
        self.record_duration.labels(outcome=outcome).observe(nanos / NANOS_PER_SECOND)


HISTOGRAMS = WorkerHistograms()

_log = logging.getLogger(__name__)


class MetricsBindError(RuntimeError):
    pass


@dataclass(frozen=True)
class MetricsServer:
    server: WSGIServer

    @property
    def host(self) -> str:
        return self.server.server_address[0]

    @property
    def port(self) -> int:
        return self.server.server_address[1]

    def close(self, timeout: float) -> None:
        """Stops serving and closes the socket, waiting at most timeout seconds. The work is in a daemon thread
        because a blocked thread of any other kind would hold up the interpreter's exit."""
        closer = threading.Thread(target=self._close, name="metrics-close", daemon=True)
        closer.start()
        closer.join(timeout)
        if closer.is_alive():
            _log.warning("metrics server not closed before the shutdown deadline")

    def _close(self) -> None:
        self.server.shutdown()
        self.server.server_close()


def _request_failed(_request, client_address) -> None:
    """socketserver's handle_error: an exception outside the WSGI app, while reading the request for example."""
    if isinstance(sys.exception(), ConnectionError):
        _log.debug("metrics client %s disconnected", client_address, exc_info=True)
    else:
        _log.warning("metrics request from %s failed", client_address, exc_info=True)


def _logging_failures(app):
    """The WSGI app, answering 500 to a failed scrape as wsgiref does, but without its traceback on stderr."""

    def wrapped(environ, start_response):
        try:
            return app(environ, start_response)
        except Exception:  # noqa: BLE001 - a collector that raised; the next scrape is served again
            _log.warning("metrics request failed", exc_info=True)
            start_response("500 Internal Server Error", [("Content-Type", "text/plain")])
            return [b"metrics failed; see the worker's log\n"]

    return wrapped


def start(host: str, port: int) -> MetricsServer:
    """settlement_worker_build_info{version} = 1 is set before the server serves (D-161, D-182)."""
    HISTOGRAMS.build_info.labels(version=logging_setup.VERSION).set(1)
    try:
        server, _thread = start_http_server(port, addr=host)
    except OSError as ex:
        raise MetricsBindError(f"cannot serve metrics on {host}:{port}: {ex}") from ex
    server.handle_error = _request_failed
    server.set_app(_logging_failures(server.get_app()))
    return MetricsServer(server)
