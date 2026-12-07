"""The real worker, with everything that would print to stderr provoked once (D-178). TEST SOURCES ONLY; main never
imports it.

It runs the real worker.main(). Just before the consumer starts, with logging configured and the metrics server up,
it sets off each source below; then the real consumer starts against whatever broker the test configured. An
unreachable one makes aiokafka log its own error.

Launched from tests/ with: python -m support.noisy_worker
"""

import asyncio
import gc
import logging
import socket
import struct
import sys
import threading
import urllib.error
import urllib.request
import warnings

from prometheus_client import REGISTRY

from settlement_worker import consumer, metrics, worker


class BrokenCollector:
    def describe(self):
        return []

    def collect(self):
        raise RuntimeError("noisy collector")


class BrokenDel:
    def __del__(self):
        raise RuntimeError("noisy del")


def _thread() -> None:
    raise RuntimeError("noisy thread")


async def _task() -> None:
    raise RuntimeError("noisy task")


def _failed_scrape(server: metrics.MetricsServer) -> None:
    collector = BrokenCollector()
    REGISTRY.register(collector)
    try:
        urllib.request.urlopen(f"http://{server.host}:{server.port}/metrics", timeout=10)
        raise AssertionError("the scrape succeeded")
    except urllib.error.HTTPError as ex:
        assert ex.code == 500, ex
    finally:
        REGISTRY.unregister(collector)


def _reset_connection(server: metrics.MetricsServer) -> None:
    """Half a request, then RST. Repeated until the server has seen one as a failed request: a reset that lands
    before accept() never reaches a handler."""
    seen, handle_error = threading.Event(), server.server.handle_error

    def spy(request, client_address) -> None:
        assert isinstance(sys.exception(), ConnectionResetError), sys.exception()
        handle_error(request, client_address)
        seen.set()

    server.server.handle_error = spy
    linger = struct.pack("hh" if sys.platform == "win32" else "ii", 1, 0)
    for _ in range(20):
        client = socket.create_connection((server.host, server.port), timeout=10)
        client.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, linger)
        client.sendall(b"GET /met")
        seen.wait(0.2)
        client.close()
        if seen.wait(1):
            return
    raise AssertionError("the metrics server never saw a reset connection")


async def _provoke(server: metrics.MetricsServer) -> None:
    warnings.warn("noisy warning", stacklevel=1)
    logging.getLogger("noisy.arguments").warning("noisy arguments %d", "not a number")
    thread = threading.Thread(target=_thread, name="noisy-thread")
    thread.start()
    thread.join()
    BrokenDel()
    task = asyncio.create_task(_task())
    await asyncio.wait({task})
    del task
    gc.collect()
    await asyncio.to_thread(_failed_scrape, server)
    await asyncio.to_thread(_reset_connection, server)


def main() -> int:
    servers = []
    start, consume = metrics.start, consumer._consume

    def recording_start(host, port):
        servers.append(start(host, port))
        return servers[0]

    async def noisy_consume(*args):
        await _provoke(servers[0])
        return await consume(*args)

    metrics.start, consumer._consume = recording_start, noisy_consume
    return worker.main()


if __name__ == "__main__":
    raise SystemExit(main())
