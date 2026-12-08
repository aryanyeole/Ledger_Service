"""Every startup exit releases what the worker had created by then (BUG-020), with the exit code and events unchanged.

Real worker processes (support/startup_fault_worker.py) with ResourceWarnings on: an unclosed consumer, producer,
asyncpg connection, socket, Redis client or metrics server is a py.warnings line on stdout (D-178). Redis itself is
never reachable here; its client still has to be closed.
"""

import socket
import sys
from datetime import UTC, datetime
from pathlib import Path

import pytest

from support import stack
from support.worker_process import start_worker

TESTS = Path(__file__).resolve().parents[1]
NO_BROKER = "127.0.0.1:9"


def _run(database, tmp_path, *, broker=NO_BROKER, module="support.startup_fault_worker", **env):
    """The worker once it has exited, with Redis and the reconciler configured."""
    settings = {
        "PYTHONPATH": str(TESTS),
        "PYTHONWARNINGS": "always::ResourceWarning",
        "REDIS_URL": "redis://127.0.0.1:9",
        "RECONCILE_INTERVAL_MS": "60000",
        **env,
    }
    with start_worker(
        database=database, bootstrap_servers=broker, group="startup-cleanup", log_dir=tmp_path,
        command=[sys.executable, "-m", module], extra_env=settings,
    ) as w:
        w.wait_exit(60)
    return w


def _assert_exit(w, code: int, event: str, text: str) -> None:
    """The exit code, and the last event with the text in its reason or error."""
    assert w.process.returncode == code, w.diagnostics()
    last = [e for e in w.lines() if e["event"] is not None][-1]
    assert last["event"] == event and text in (last.get("reason") or last["error"]), last


def _leaks(w) -> list[str]:
    """What was left open: every ResourceWarning, and the libraries' own "Unclosed ..." errors."""
    messages = [e["message"] for e in w.lines() if e["event"] is None]
    assert w.stderr_path.read_text(encoding="utf-8") == ""
    return [m for m in messages if "ResourceWarning" in m or m.startswith("Unclosed")]


def test_unreachable_database(migrated_db, tmp_path):
    w = _run(migrated_db, tmp_path, POSTGRES_PORT="9")
    _assert_exit(w, 1, "worker_stopped", "db_unavailable: ")
    assert _leaks(w) == []


def test_refused_role(migrated_db, tmp_path):
    w = _run(migrated_db, tmp_path, module="support.wrong_role_worker", WRONG_ROLE_PASSWORD=stack.APP_PASSWORD)
    _assert_exit(w, 2, "config_invalid", "connected as ledger_api_app")
    assert _leaks(w) == []


def test_metrics_port_in_use(migrated_db, tmp_path):
    with socket.socket() as holder:
        if sys.platform == "win32":
            holder.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
        holder.bind(("127.0.0.1", 0))
        holder.listen()
        w = _run(migrated_db, tmp_path, WORKER_METRICS_PORT=str(holder.getsockname()[1]))
    _assert_exit(w, 2, "config_invalid", "cannot serve metrics on")
    assert _leaks(w) == []


def test_unreachable_broker(migrated_db, tmp_path):
    w = _run(migrated_db, tmp_path)
    _assert_exit(w, 1, "worker_stopped", "broker_unavailable: ")
    assert _leaks(w) == []


def test_broker_lost_between_the_producer_and_the_consumer(migrated_db, kafka, tmp_path):
    """The producer is connected, and so is the consumer when its start fails."""
    w = _run(migrated_db, tmp_path, broker=kafka.bootstrap_servers, STARTUP_FAULT="consumer-start")
    _assert_exit(w, 1, "worker_stopped", "broker_unavailable: KafkaConnectionError: startup fault")
    assert _leaks(w) == []


@pytest.mark.parametrize("fault", ["system-accounts", "reconciler", "producer", "producer-start"])
def test_an_unexpected_error_during_startup(migrated_db, tmp_path, fault):
    w = _run(migrated_db, tmp_path, STARTUP_FAULT=fault)
    _assert_exit(w, 1, "worker_crashed", "RuntimeError: startup fault")
    assert _leaks(w) == []


@pytest.mark.parametrize(
    "broker",
    [
        "broker.invalid",
        "broker.invalid:0",
        "broker.invalid:notaport",
        "kafka://broker.invalid:9092",
        "user:hunter2@broker.invalid:9092",
        "broker.invalid:9092,,broker.invalid:9093",
        "broker..invalid:9092",
    ],
)
def test_malformed_broker_address(migrated_db, tmp_path, broker):
    """Configuration (D-109, BUG-022): exit 2 before anything is opened, with config_invalid as the only line. A
    worker that accepted the value couldn't harm a local broker: .invalid never resolves, and aiokafka reads the empty
    entry as this machine's port 9092, where the topic isn't the real one."""
    w = _run(migrated_db, tmp_path, broker=broker, LEDGER_PAYMENTS_TOPIC="startup-cleanup")
    _assert_exit(w, 2, "config_invalid", "KAFKA_BOOTSTRAP_SERVERS ")
    assert len(w.lines()) == 1, w.diagnostics()
    assert "hunter2" not in w.diagnostics()


def test_two_hanging_closes_share_one_deadline(migrated_db, tmp_path):
    """The consumer's and the producer's closes hang after a failed start (D-179): from the failed connection to the
    process's end takes 5 s plus at most 3 (a limit per close would take 10), and the DB connection isn't left open."""
    w = _run(migrated_db, tmp_path, STARTUP_FAULT="closes-hang")
    exited = datetime.now(UTC)
    _assert_exit(w, 1, "worker_stopped", "broker_unavailable: ")
    [refused] = [e for e in w.lines() if e.get("logger") == "aiokafka"]
    exit_s = (exited - datetime.fromisoformat(refused["timestamp"])).total_seconds()
    print(f"HUNG_CLOSES exit_s={exit_s:.1f}")
    assert exit_s <= 5 + 3, w.diagnostics()
    messages = [e["message"] for e in w.lines() if e["event"] is None]
    assert "Kafka consumer not closed before the shutdown deadline" in messages, messages
    assert "DLQ producer not closed before the shutdown deadline" in messages, messages
    assert "DB connection not closed (TimeoutError): terminated" in messages, messages
    assert [m for m in messages if "unclosed connection" in m] == []  # asyncpg's: neither closed nor terminated
