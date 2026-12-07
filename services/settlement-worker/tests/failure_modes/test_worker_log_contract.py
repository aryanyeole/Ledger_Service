"""Every stdout line of a real worker follows docs/observability/log-contract.md (D-156, D-159)."""

import json
import re

import pytest

from support.failure_kit import fresh_group, funded_pair
from support.worker_process import GIT_SHA, start_worker

TIMESTAMP = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{6}Z")


@pytest.mark.parametrize("git_sha, version", [(GIT_SHA, GIT_SHA), (None, "unknown")], ids=["git-sha", "no-git-sha"])
def test_every_line_has_the_contract_keys(fm, git_sha, version):
    group = fresh_group(fm, f"log-contract-{version}")
    customer, merchant = funded_pair(fm)
    payment = fm.api.authorize(customer, merchant, "10.00")
    fm.publish(payment)
    with start_worker(
        database=fm.database,
        bootstrap_servers=fm.kafka.bootstrap_servers,
        group=group,
        log_dir=fm.log_dir,
        extra_env={"RECONCILE_INTERVAL_MS": "1000"},
        git_sha=git_sha,
    ) as w:
        w.wait_for("payment_settled", payment_id=str(payment))
        w.wait_for("reconciliation_completed")
        assert w.stop() == 0, w.diagnostics()

    # The raw text: a line that isn't JSON fails here.
    lines = [json.loads(line) for line in w.stdout_path.read_text(encoding="utf-8").splitlines()]
    assert lines
    for line in lines:
        assert {"timestamp", "level", "service", "version", "correlation_id", "event"} <= set(line), line
        assert TIMESTAMP.fullmatch(line["timestamp"]), line
        assert line["level"] in ("info", "warning", "error", "critical"), line
        assert (line["service"], line["version"]) == ("settlement-worker", version), line
        if line["event"] is None:  # a library's line (D-178)
            assert line["logger"] and "message" in line, line

    names = [line["event"] for line in lines]
    if git_sha is None:
        assert names.count("version_unknown") == 1, names
        warning = lines[names.index("version_unknown")]
        assert (warning["level"], warning["reason"]) == ("warning", "unset")
        assert names.index("worker_started") > names.index("version_unknown")
    else:
        assert "version_unknown" not in names
