"""The worker's /metrics endpoint (D-113), on real worker processes.

- A worker on port 0 reports the port it bound in metrics_listening, before it joins the consumer
  group, and serves the default registry: 200, text/plain, python_info (process_* metrics exist on
  Linux only and aren't asserted). A stop still exits 0.
- A port that can't be bound is invalid configuration: config_invalid, exit 2, nothing else. The
  holder socket is exclusive on Windows, where the server's SO_REUSEADDR would otherwise let the
  worker bind a port that is already held; on Linux a listening holder is enough.
- A worker that refuses its role opens no port: the role check comes first.
- Histograms (D-162, D-163, D-182): before any record, every label combination of the three exists with exactly its
  bucket list, pinned here as literals (the lock-wait one is ledger-api's LockWaitTimerTest.BUCKETS too), count 0,
  and no quantile or summary series.
- settlement_worker_build_info (D-161, D-182): one series, version = the harness's GIT_SHA, value 1.
Red evidence (D-051): starting the server before the role check makes test_role_refusal_opens_no_metrics_port fail;
removing the build_info set makes test_build_info_carries_the_version fail.
"""

import json
import os
import socket
import subprocess
import sys
import urllib.request
from pathlib import Path

from support import stack
from support.exposition import body, bucket_bounds, parse, series, value
from support.worker_process import GIT_SHA, start_worker

TESTS = Path(__file__).resolve().parents[1]

# Startup fails before the consumer is created, so these workers never reach a broker.
NO_BROKER = "127.0.0.1:9"

# D-162's bounds as the exposition writes them. LOCK_WAIT is the same list as ledger-api's LockWaitTimerTest.BUCKETS.
LOCK_WAIT = ["0.001", "0.0025", "0.005", "0.01", "0.025", "0.05", "0.1", "0.25", "0.5", "1.0", "2.5", "5.0", "+Inf"]
RECORD_DURATION = ["0.005", "0.01", "0.025", "0.05", "0.1", "0.25", "0.5", "1.0", "2.5", "5.0", "10.0", "30.0", "+Inf"]
AUTHORIZE_TO_TERMINAL = ["0.5", "1.0", "2.5", "5.0", "10.0", "30.0", "60.0", "120.0", "300.0", "600.0", "1800.0", "+Inf"]
HISTOGRAMS = {
    "settlement_lock_wait_seconds": (
        LOCK_WAIT,
        [{"operation": o, "outcome": r} for o in ("settle", "release") for r in ("acquired", "timeout")],
    ),
    "settlement_authorize_to_terminal_seconds": (
        AUTHORIZE_TO_TERMINAL,
        [{"outcome": o} for o in ("settled", "released")],
    ),
    "settlement_record_duration_seconds": (
        RECORD_DURATION,
        [
            {"outcome": o}
            for o in (
                "settled", "released", "duplicate_skipped", "payment_not_authorized", "own_event", "dead_lettered",
                "retried", "offset_commit_failed",
            )
        ],
    ),
}


def _events(lines: list[dict]) -> list[str]:
    return [line["event"] for line in lines]


def test_metrics_endpoint(migrated_db, kafka, tmp_path):
    with start_worker(
        database=migrated_db, bootstrap_servers=kafka.bootstrap_servers, group="metrics-endpoint", log_dir=tmp_path
    ) as worker:
        started = worker.wait_for("worker_started")
        # The harness strips REDIS_ (D-137), so every existing stack runs without a Redis client (D-152).
        assert started["balance_invalidation"] == "no_redis"
        assert started["level"] == "info"
        listening = worker.wait_for("metrics_listening")
        assert listening["host"] == "127.0.0.1"
        assert listening["level"] == "info"
        assert listening["correlation_id"] is None
        port = worker.metrics_port()
        assert port > 0
        names = _events(worker.lines())
        assert names.index("metrics_listening") < names.index("worker_started"), names

        with urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics", timeout=10) as response:
            status = response.status
            content_type = response.headers["Content-Type"]
            body = response.read().decode("utf-8")
        assert status == 200
        assert content_type.startswith("text/plain"), content_type
        assert "python_info" in body

        assert worker.stop() == 0, worker.diagnostics()
    assert [name for name in _events(worker.lines()) if name is not None][-1] == "worker_stopped"


def _scrape_idle_worker(migrated_db, kafka, tmp_path, group: str) -> str:
    """The /metrics text of a worker that has joined its group and processed nothing."""
    with start_worker(database=migrated_db, bootstrap_servers=kafka.bootstrap_servers, group=group, log_dir=tmp_path) as worker:
        worker.wait_for("worker_started")
        text = body(worker.metrics_port())
        assert worker.stop() == 0, worker.diagnostics()
    return text


def test_histograms_exist_from_startup_with_their_buckets(migrated_db, kafka, tmp_path):
    text = _scrape_idle_worker(migrated_db, kafka, tmp_path, "metrics-histograms")
    samples = parse(text)
    for name, (bounds, label_sets) in HISTOGRAMS.items():
        assert f"# TYPE {name} histogram" in text, name
        assert sorted(sorted(dict(labels).items()) for labels in series(samples, f"{name}_count")) == sorted(
            sorted(ls.items()) for ls in label_sets
        ), name
        for labels in label_sets:
            assert bucket_bounds(samples, name, **labels) == bounds, (name, labels)
            assert value(samples, f"{name}_count", **labels) == 0, (name, labels)
            assert value(samples, f"{name}_sum", **labels) == 0, (name, labels)
            assert all(value(samples, f"{name}_bucket", le=le, **labels) == 0 for le in bounds), (name, labels)
    assert "quantile=" not in text
    assert " summary" not in text


def test_build_info_carries_the_version(migrated_db, kafka, tmp_path):
    samples = parse(_scrape_idle_worker(migrated_db, kafka, tmp_path, "metrics-build-info"))
    assert series(samples, "settlement_worker_build_info") == {frozenset({("version", GIT_SHA)}): 1}


def _held_port() -> socket.socket:
    holder = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    if hasattr(socket, "SO_EXCLUSIVEADDRUSE"):  # Windows only
        holder.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
    holder.bind(("127.0.0.1", 0))
    holder.listen()
    return holder


def test_bind_failure_is_config_invalid(migrated_db, tmp_path):
    with _held_port() as holder:
        port = holder.getsockname()[1]
        with start_worker(
            database=migrated_db,
            bootstrap_servers=NO_BROKER,
            group="metrics-bind-failure",
            log_dir=tmp_path,
            extra_env={"WORKER_METRICS_PORT": str(port)},
        ) as worker:
            assert worker.wait_exit(60) == 2, worker.diagnostics()
    lines = worker.lines()
    assert _events(lines) == ["config_invalid"], lines
    assert f"127.0.0.1:{port}" in lines[0]["error"]


def test_role_refusal_opens_no_metrics_port(migrated_db):
    env = {
        k: v
        for k, v in os.environ.items()
        if k != "PYTHONUNBUFFERED" and not k.startswith(("FAULT_", "NAIVE_", "WORKER_"))
    }
    env.update(
        POSTGRES_HOST=migrated_db.host,
        POSTGRES_PORT=str(migrated_db.port),
        POSTGRES_DB=migrated_db.name,
        SETTLEMENT_WORKER_PASSWORD=stack.WORKER_PASSWORD,
        WRONG_ROLE_PASSWORD=stack.APP_PASSWORD,
        KAFKA_BOOTSTRAP_SERVERS=NO_BROKER,
        WORKER_METRICS_PORT="0",
    )
    result = subprocess.run(
        [sys.executable, "-m", "support.wrong_role_worker"],
        cwd=TESTS,
        env={**env, "GIT_SHA": GIT_SHA},
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    lines = [json.loads(line) for line in result.stdout.splitlines() if line.strip()]
    assert "metrics_listening" not in _events(lines), lines
    assert result.returncode == 2, result
    assert _events(lines) == ["config_invalid"], lines
    assert "connected as ledger_api_app, expected settlement_worker" in lines[0]["error"]
    assert result.stderr == ""
