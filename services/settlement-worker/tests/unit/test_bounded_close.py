"""A close that hangs or fails neither holds up the worker's exit nor raises into it (BUG-020, D-179)."""

import asyncio
import threading
import time

import pytest

from settlement_worker import consumer, metrics


def test_closes_share_one_deadline_and_the_rest_still_run(monkeypatch, caplog):
    """Newest first. The first close uses up the deadline; of the rest, the one that has to wait is cancelled at once
    and the one that doesn't completes."""
    monkeypatch.setattr(consumer, "SHUTDOWN_DEADLINE_SECONDS", 0.5)
    ran = []

    def closing(name, *, hangs):
        async def close():
            ran.append(name)
            if hangs:
                try:
                    await asyncio.Event().wait()
                except asyncio.CancelledError:
                    ran.append(f"{name} cancelled")
                    raise

        return close

    async def scenario():
        async with consumer._Resources() as resources:
            resources.add("quick", closing("quick", hangs=False))
            resources.add("second", closing("second", hangs=True))
            resources.add("first", closing("first", hangs=True))
        assert resources.left() == 0

    started = time.monotonic()
    asyncio.run(scenario())
    assert 0.4 < time.monotonic() - started < 0.9  # two limits of 0.5 would be 1.0
    assert [name for name in ran if "cancelled" not in name] == ["first", "second", "quick"]
    assert {name for name in ran if "cancelled" in name} == {"first cancelled", "second cancelled"}
    assert [r.getMessage() for r in caplog.records] == [
        "first not closed before the shutdown deadline",
        "second not closed before the shutdown deadline",
    ]


def test_a_failing_close_is_logged_and_the_original_error_stands(caplog):
    async def fail():
        raise RuntimeError("close failed")

    async def scenario():
        async with consumer._Resources() as resources:
            resources.add("thing", fail)
            raise ValueError("startup")

    with pytest.raises(ValueError, match="startup"):
        asyncio.run(scenario())
    [record] = caplog.records
    assert (record.levelname, record.getMessage()) == ("WARNING", "thing: close failed")
    assert str(record.exc_info[1]) == "close failed"


def test_a_metrics_server_that_hangs_is_abandoned_in_a_daemon_thread(caplog):
    release = threading.Event()

    class Hanging:
        def shutdown(self):
            release.wait()

        def server_close(self):
            pass

    started = time.monotonic()
    metrics.MetricsServer(Hanging()).close(0.1)
    assert time.monotonic() - started < 5
    [closer] = [t for t in threading.enumerate() if t.name == "metrics-close"]
    assert closer.daemon
    assert [r.getMessage() for r in caplog.records] == ["metrics server not closed before the shutdown deadline"]
    release.set()
    closer.join(5)
