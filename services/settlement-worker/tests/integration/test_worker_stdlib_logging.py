"""What Python and the libraries would print to stderr is on stdout as framework lines (D-156, D-178): one real worker
process, support/noisy_worker.py, with each source provoked once and a broker that can't be reached.

Red evidence (D-051): without the root handler, aiokafka's error is on stderr.
"""

import json
import sys
from pathlib import Path

from support.worker_process import GIT_SHA, start_worker

TESTS = Path(__file__).resolve().parents[1]
NO_BROKER = "127.0.0.1:9"
KEYS = {"timestamp", "level", "service", "version", "correlation_id", "event", "logger", "message"}


def test_library_output_is_framework_lines_on_stdout(migrated_db, tmp_path):
    with start_worker(
        database=migrated_db,
        bootstrap_servers=NO_BROKER,
        group="stdlib-logging",
        log_dir=tmp_path,
        command=[sys.executable, "-m", "support.noisy_worker"],
        extra_env={"PYTHONPATH": str(TESTS)},
    ) as w:
        assert w.wait_exit(60) == 1, w.diagnostics()

    assert w.stderr_path.read_text(encoding="utf-8") == ""
    lines = [json.loads(line) for line in w.stdout_path.read_text(encoding="utf-8").splitlines()]
    assert [e["event"] for e in lines if e["event"]] == ["metrics_listening", "worker_stopped"], lines
    [stopped] = [e for e in lines if e["event"] == "worker_stopped"]
    assert stopped["reason"].startswith("broker_unavailable: "), stopped

    # BUG-020 (open): the failed start also leaves the consumer unclosed, which aiokafka reports. Drop this filter
    # with the fix.
    framework = [e for e in lines if e["event"] is None and not e["message"].startswith("Unclosed AIOKafkaConsumer")]
    for line in framework:
        assert set(line) - {"stack_trace"} == KEYS, line
        assert (line["service"], line["version"], line["correlation_id"]) == ("settlement-worker", GIT_SHA, None)

    def one(logger: str, level: str, text: str, raised: str | None) -> None:
        """Exactly one line from the logger, with the exception in its stack_trace (None: no stack_trace)."""
        found = [e for e in framework if e["logger"] == logger]
        assert len(found) == 1, (logger, framework)
        assert found[0]["level"] == level and text in found[0]["message"], found
        if raised is None:
            assert "stack_trace" not in found[0], found
        else:
            assert found[0]["stack_trace"].startswith("Traceback") and raised in found[0]["stack_trace"], found

    one("py.warnings", "warning", "UserWarning: noisy warning", None)
    one("noisy.arguments", "warning", "noisy arguments %d", "TypeError: %d format")
    one("threading", "error", "Exception in thread noisy-thread", "RuntimeError: noisy thread")
    one("__main__.BrokenDel.__del__", "warning", "Exception ignored", "RuntimeError: noisy del")
    one("asyncio", "error", "Task exception was never retrieved", "RuntimeError: noisy task")
    # The failed scrape only: the reset connection, which noisy_worker waits for, is debug and dropped.
    one("settlement_worker.metrics", "warning", "metrics request failed", "RuntimeError: noisy collector")
    one("aiokafka", "error", 'Unable connect to "127.0.0.1:9"', None)
    assert len(framework) == 7, framework
