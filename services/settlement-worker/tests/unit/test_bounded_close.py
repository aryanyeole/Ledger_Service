"""A close that hangs or fails neither holds up the worker's exit nor raises into it (BUG-020)."""

import asyncio
import threading
import time

from settlement_worker import consumer, metrics


def test_a_hanging_close_is_cancelled_at_the_timeout(monkeypatch, caplog):
    monkeypatch.setattr(consumer, "CLOSE_TIMEOUT_SECONDS", 0.1)
    cancelled = []

    async def hang():
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled.append(True)
            raise

    asyncio.run(consumer._close("thing", hang))
    assert cancelled == [True]
    assert [r.getMessage() for r in caplog.records] == ["thing not closed within 0.1 s"]


def test_a_failing_close_is_logged_not_raised(caplog):
    async def fail():
        raise RuntimeError("close failed")

    asyncio.run(consumer._close("thing", fail))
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
    assert [r.getMessage() for r in caplog.records] == ["metrics server not closed within 0.1 s"]
    release.set()
    closer.join(5)
