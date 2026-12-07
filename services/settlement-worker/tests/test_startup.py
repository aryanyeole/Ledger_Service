"""The entry point refuses to start without a valid configuration (D-081, D-090).

Its only output is one JSON line on stdout, config_invalid at error level, with nothing on
stderr, and the exit code is 2.
"""

import json
import os
import subprocess
import sys

import pytest

from support.worker_process import GIT_SHA


# version_unknown comes just before worker_started, so a refused start never logs it (D-159).
@pytest.mark.parametrize("git_sha, version", [(GIT_SHA, GIT_SHA), (None, "unknown"), ("NOT-A-SHA", "unknown")])
def test_entrypoint_refuses_to_start_without_configuration(git_sha, version):
    env = {
        k: v
        for k, v in os.environ.items()
        if k not in ("SETTLEMENT_WORKER_PASSWORD", "GIT_SHA") and not k.startswith("FAULT_")
    }
    if git_sha is not None:
        env["GIT_SHA"] = git_sha
    env["WORKER_METRICS_PORT"] = "0"
    result = subprocess.run(
        [sys.executable, "-m", "settlement_worker"],
        capture_output=True,
        text=True,
        timeout=30,
        env=env,
    )

    assert result.returncode == 2, result.stdout + result.stderr
    assert result.stderr == ""

    lines = result.stdout.splitlines()
    assert len(lines) == 1, lines

    record = json.loads(lines[0])
    assert set(record) == {"event", "error", "service", "version", "correlation_id", "level", "timestamp"}
    assert record["event"] == "config_invalid"
    assert record["error"] == "SETTLEMENT_WORKER_PASSWORD is required"
    assert record["service"] == "settlement-worker"
    assert record["version"] == version
    assert record["correlation_id"] is None
    assert record["level"] == "error"
