"""The real worker, with one startup step made to fail (BUG-020). TEST SOURCES ONLY; main never imports it.

STARTUP_FAULT names the step (FAULTS below; unset: none). After the real worker.main() returns, a metrics server or a
Redis client that was created but never closed is reported as a ResourceWarning, as asyncpg, aiokafka and the
standard library do for theirs. Run with PYTHONWARNINGS=always::ResourceWarning, every leak is a py.warnings line.

Launched from tests/ with: python -m support.startup_fault_worker
"""

import asyncio
import itertools
import os
import warnings

from aiokafka import AIOKafkaConsumer
from aiokafka.errors import KafkaConnectionError

from settlement_worker import consumer, dlq, metrics, reconcile, redis_client, settlement, worker


def _raise(*_args, **_kwargs):
    raise RuntimeError("startup fault")


async def _raise_async(*_args, **_kwargs):
    raise RuntimeError("startup fault")


async def _connect_then_fail(self):
    await self._client.bootstrap()
    raise KafkaConnectionError("startup fault")


async def _hang(_self):
    await asyncio.Event().wait()


FAULTS = {
    "system-accounts": (settlement, "system_account_ids", _raise_async),
    "reconciler": (reconcile, "Reconciler", _raise),
    "producer": (dlq, "DlqProducer", _raise),
    "producer-start": (dlq.DlqProducer, "start", _raise_async),
    "consumer-start": (AIOKafkaConsumer, "start", _connect_then_fail),
    "closes-hang": (AIOKafkaConsumer, "stop", _hang, dlq.DlqProducer, "stop", _hang),
}


def main() -> int:
    servers, clients, closed = [], [], []
    start, create = metrics.start, redis_client.create

    def recording_start(host, port):
        servers.append(start(host, port))
        return servers[-1]

    def recording_create(url):
        client = create(url)
        clients.append(client)
        aclose = client.aclose

        async def recording_aclose():
            await aclose()
            closed.append(client)

        client.aclose = recording_aclose
        return client

    metrics.start, redis_client.create = recording_start, recording_create
    fault = os.environ.get("STARTUP_FAULT")
    if fault:
        for patch in itertools.batched(FAULTS[fault], 3):
            setattr(*patch)
    code = worker.main()
    if any(server.server.socket.fileno() != -1 for server in servers):
        warnings.warn("unclosed metrics server", ResourceWarning, stacklevel=1)
    if len(closed) != len(clients):
        warnings.warn("unclosed Redis client", ResourceWarning, stacklevel=1)
    return code


if __name__ == "__main__":
    raise SystemExit(main())
