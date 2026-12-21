"""Kafka client for scripts\\exporter-smoke.ps1 (D-166). Test tooling, not service code.

Runs inside the settlement-worker image on the Compose network, so it uses the pinned aiokafka 0.14.0 and the broker's
internal listener. One JSON object per stdout line; any error prints "error" and exits 1.

  setup --topic T --partitions P --per-partition R --delete-before D
      creates T, produces R records to each partition, then deletes the records before offset D on every partition,
      so the oldest offset is D (the derived lag must subtract it, not assume 0).
  group --topic T --group G --commit 3,5,- [--hold]
      joins G by subscription (auto-commit off), waits until it owns every partition, and commits exactly the given
      offset on each partition ("-" = no commit there; all "-" = a group that never commits). Prints "committed".
      With --hold it stays a member (partitions paused, so polling keeps it alive without fetching) until SIGTERM.
      Then it leaves (consumer.stop() sends LeaveGroup; auto-commit is off, so nothing more is committed), prints
      "left" and exits 0.
"""
import argparse
import asyncio
import json
import signal
import sys

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition
from aiokafka.admin import AIOKafkaAdminClient, NewTopic, RecordsToDelete


def emit(event: str, **fields) -> None:
    print(json.dumps({"event": event, **fields}, sort_keys=True), flush=True)


async def setup(args: argparse.Namespace) -> None:
    admin = AIOKafkaAdminClient(bootstrap_servers=args.bootstrap)
    await admin.start()
    try:
        await admin.create_topics([NewTopic(args.topic, num_partitions=args.partitions, replication_factor=1)])
        emit("topic_created", topic=args.topic, partitions=args.partitions)
        producer = AIOKafkaProducer(bootstrap_servers=args.bootstrap, acks="all")
        await producer.start()
        try:
            for p in range(args.partitions):
                for i in range(args.per_partition):
                    await producer.send_and_wait(args.topic, value=f"p{p}-r{i}".encode(), partition=p)
        finally:
            await producer.stop()
        emit("produced", per_partition=args.per_partition, total=args.per_partition * args.partitions)
        if args.delete_before > 0:
            low = await admin.delete_records(
                {TopicPartition(args.topic, p): RecordsToDelete(args.delete_before) for p in range(args.partitions)})
            emit("records_deleted", low_watermarks={str(tp.partition): w for tp, w in sorted(low.items(), key=lambda kv: kv[0].partition)})
    finally:
        await admin.close()


async def group(args: argparse.Namespace) -> None:
    spec = args.commit.split(",")
    wanted = {TopicPartition(args.topic, p): int(c) for p, c in enumerate(spec) if c != "-"}
    stop = asyncio.Event()
    asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, stop.set)

    consumer = AIOKafkaConsumer(bootstrap_servers=args.bootstrap, group_id=args.group, enable_auto_commit=False,
                                auto_offset_reset="earliest")
    await consumer.start()
    try:
        consumer.subscribe([args.topic])
        loop = asyncio.get_running_loop()
        deadline = loop.time() + args.timeout
        seen = {tp: 0 for tp in wanted}
        # Own every partition first, then read until each committed partition has delivered its committed offset - 1.
        while len(consumer.assignment()) < len(spec) or any(seen[tp] < wanted[tp] for tp in wanted):
            if loop.time() > deadline:
                raise TimeoutError(f"assignment {sorted(tp.partition for tp in consumer.assignment())}, consumed {seen} "
                                   f"of {wanted} within {args.timeout} s")
            batches = await consumer.getmany(timeout_ms=500)
            for tp, records in batches.items():
                for record in records:
                    if tp in wanted and record.offset < wanted[tp]:
                        seen[tp] = max(seen[tp], record.offset + 1)
        if wanted:
            await consumer.commit(dict(wanted))
        committed = {str(p): await consumer.committed(TopicPartition(args.topic, p)) for p in range(len(spec))}
        emit("committed", group=args.group, committed=committed)

        if args.hold:
            consumer.pause(*consumer.assignment())
            while not stop.is_set():
                await consumer.getmany(timeout_ms=500)
    finally:
        await consumer.stop()
    emit("left", group=args.group)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--bootstrap", required=True)
    parser.add_argument("--timeout", type=int, default=60)
    commands = parser.add_subparsers(dest="command", required=True)
    s = commands.add_parser("setup")
    s.add_argument("--topic", required=True)
    s.add_argument("--partitions", type=int, required=True)
    s.add_argument("--per-partition", type=int, required=True)
    s.add_argument("--delete-before", type=int, default=0)
    g = commands.add_parser("group")
    g.add_argument("--topic", required=True)
    g.add_argument("--group", required=True)
    g.add_argument("--commit", required=True, help='comma-separated offsets, one per partition; "-" = no commit')
    g.add_argument("--hold", action="store_true")
    args = parser.parse_args()
    try:
        asyncio.run(setup(args) if args.command == "setup" else group(args))
        return 0
    except Exception as exc:  # noqa: BLE001 - reported to the driving script, which fails the smoke
        emit("error", exception_class=type(exc).__name__, message=str(exc))
        return 1


if __name__ == "__main__":
    sys.exit(main())
