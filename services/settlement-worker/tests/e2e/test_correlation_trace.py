"""Correlation-trace proof (D-172): one correlation id per payment, API -> outbox -> relay -> Kafka -> worker -> DB.

21 payments behind one start gate: 20 send their own X-Correlation-Id, one sends none and carries the id the API
generates (D-056), read from the response header. For each payment P with correlation id X and authorize event E:

(1) ledger-api: one request_completed line with X, route /v1/payments, status 201, service ledger-api and the
    harness's GIT_SHA as version (the e2e stack sets it explicitly, D-172); the response echoes X.
(2) one outbox_published line with X, E, and the record's partition p and offset o.
(3) the Kafka record at (p, o): key P, header correlation_id X, envelope correlation_id X, event_id E.
(4) the worker: processor_called with P, X and the same topic/partition/offset (it has no event_id; the record at
    those coordinates carries E), and payment_settled or payment_released with E, P, X and the same coordinates.
(5) transactions: the PAYMENT_AUTHORIZE row by kind, reference P and correlation_id X; the PAYMENT_SETTLE or
    PAYMENT_RELEASE row with X, linked to the worker's line by transaction_id. The result outbox row's headers
    carry X.
(6) one-to-one: across every line, record and row that names one of these payments, their events, or carries one
    of their ids, each correlation id maps to exactly one payment and each payment to exactly one id (a missing
    id counts as another one).
(7) the request without a header: the response carries a generated id, unlike any sent one, and it passes (1)-(6).

Every check runs and reports its problems, so a failure names each check it breaks (the red runs rely on that).
The worker's group is committed at the topic's end before it starts (D-123): it sees only these payments.
"""

import asyncio
import json
import re
import threading
import time
import uuid
from collections import defaultdict
from pathlib import Path

from aiokafka import AIOKafkaConsumer, TopicPartition

from support.failure_kit import fresh_group
from support.stack import TOPIC
from support.worker_process import GIT_SHA, start_worker, wait_quiescent

WITH_HEADER = 20
DECLINED_EVERY = 5  # every fifth sent payment has cents 13: the processor declines it, the worker releases it
UUID_PATTERN = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
CHECKS = {
    1: "request_completed",
    2: "outbox_published",
    3: "Kafka record",
    4: "worker lines",
    5: "database rows",
    6: "one-to-one",
    7: "no header",
}


def run(coro):
    return asyncio.run(coro)


def _jar_lines(path: Path, offset: int) -> list[dict]:
    """The jar's JSON lines written after offset. Its stderr shares the file, so only lines starting with { are
    log lines; one of those that doesn't parse fails the test."""
    with open(path, "rb") as f:
        f.seek(offset)
        text = f.read().decode("utf-8", errors="replace")
    complete = text[: text.rfind("\n") + 1]
    lines = []
    for raw in complete.splitlines():
        if raw.lstrip().startswith("{"):
            try:
                lines.append(json.loads(raw))
            except json.JSONDecodeError as ex:
                raise AssertionError(f"unparseable JSON line in the jar's log: {raw!r}") from ex
    return lines


async def _fetch(e2e, query, *args):
    conn = await e2e.app_db.connect()
    try:
        return await conn.fetch(query, *args)
    finally:
        await conn.close()


async def _quiescent(e2e, group, payment_ids, worker):
    conn = await e2e.app_db.connect()
    try:
        await wait_quiescent(
            app_conn=conn,
            bootstrap_servers=e2e.kafka.bootstrap_servers,
            group=group,
            payment_ids=payment_ids,
            check=lambda: None if worker.process.poll() is None else f"worker exited:\n{worker.diagnostics()}",
        )
    finally:
        await conn.close()


async def _records(bootstrap: str, coordinates: list[tuple[int, int]]) -> dict[tuple[int, int], object]:
    """The record at each (partition, offset) of the payments topic, read by assignment (no group)."""
    consumer = AIOKafkaConsumer(bootstrap_servers=bootstrap, enable_auto_commit=False)
    await consumer.start()
    try:
        found = {}
        for partition, offset in coordinates:
            tp = TopicPartition(TOPIC, partition)
            consumer.assign([tp])
            consumer.seek(tp, offset)
            record = await asyncio.wait_for(consumer.getone(tp), timeout=15)
            assert (record.partition, record.offset) == (partition, offset), (record.partition, record.offset)
            found[(partition, offset)] = record
        return found
    finally:
        await consumer.stop()


def _wait_for_jar_lines(path: Path, offset: int, event_ids: set[str], timeout: float = 30) -> list[dict]:
    """The relay logs each line after its record is acked; wait until every event has one."""
    deadline = time.monotonic() + timeout
    while True:
        lines = _jar_lines(path, offset)
        logged = {line.get("event_id") for line in lines if line.get("event") == "outbox_published"}
        if event_ids <= logged or time.monotonic() > deadline:
            return lines
        time.sleep(0.2)


def test_correlation_id_traced_from_api_through_kafka_to_the_worker(e2e):
    api = e2e.api
    jar_log = e2e.log_dir / "ledger-api.log"

    # Fixtures: one merchant, one funded customer per payment, so no payment waits on another's balance.
    merchant = api.create_account("MERCHANT")
    customers = []
    for _ in range(WITH_HEADER + 1):
        customer = api.create_account("CUSTOMER")
        api.deposit(customer, "100.00")
        customers.append(customer)
    sent_ids = [str(uuid.uuid4()) for _ in range(WITH_HEADER)]
    requests = [
        (customers[i], f"{10 + i}.13" if i % DECLINED_EVERY == DECLINED_EVERY - 1 else f"{10 + i}.00", sent_ids[i])
        for i in range(WITH_HEADER)
    ] + [(customers[WITH_HEADER], "45.00", None)]

    group = fresh_group(e2e, f"e2e-trace-{uuid.uuid4().hex[:8]}")
    jar_offset = jar_log.stat().st_size

    gate = threading.Barrier(len(requests))
    responses: list = [None] * len(requests)

    def send(index: int) -> None:
        customer, amount, correlation_id = requests[index]
        gate.wait(timeout=60)
        responses[index] = api.authorize_with_headers(customer, merchant, amount, correlation_id=correlation_id)

    with start_worker(
        database=e2e.database, bootstrap_servers=e2e.kafka.bootstrap_servers, group=group, log_dir=e2e.log_dir
    ) as worker:
        threads = [threading.Thread(target=send, args=(i,)) for i in range(len(requests))]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=120)
        assert all(r is not None for r in responses), responses
        for (status, _headers, body), request in zip(responses, requests):
            assert status == 201, (request, status, body)
        payments = [uuid.UUID(body["payment_id"]) for _status, _headers, body in responses]
        run(_quiescent(e2e, group, payments, worker))

        outbox = run(
            _fetch(
                e2e,
                "SELECT event_id, message_key, event_type, topic, headers::text AS headers FROM outbox "
                "WHERE message_key = ANY($1::text[]) ORDER BY id",
                [str(p) for p in payments],
            )
        )
        jar = _wait_for_jar_lines(jar_log, jar_offset, {str(r["event_id"]) for r in outbox})
        worker_lines = worker.lines()
        assert worker.stop() == 0, worker.diagnostics()
    assert worker.events("processing_failed") == [], worker.diagnostics()

    transactions = run(
        _fetch(
            e2e,
            "SELECT id, kind, reference, correlation_id FROM transactions WHERE reference = ANY($1::text[]) "
            "OR correlation_id = ANY($2::text[]) ORDER BY id",
            [str(p) for p in payments],
            [h.get("x-correlation-id") for _s, h, _b in responses if h.get("x-correlation-id")],
        )
    )
    statuses = {
        r["id"]: r["status"]
        for r in run(_fetch(e2e, "SELECT id, status FROM payments WHERE id = ANY($1::uuid[])", payments))
    }

    problems: dict[int, list[str]] = defaultdict(list)
    headerless = payments[WITH_HEADER]

    # The id each payment carries: the one sent, or (7) the one the API generated, from the response header.
    expected: dict[uuid.UUID, str] = {}
    for index, (payment, (_status, headers, _body)) in enumerate(zip(payments, responses)):
        echoed = headers.get("x-correlation-id")
        sent = requests[index][2]
        if sent is not None:
            if echoed != sent:
                problems[1].append(f"{payment}: response X-Correlation-Id {echoed!r}, sent {sent!r}")
            expected[payment] = sent
        else:
            if echoed is None or not UUID_PATTERN.fullmatch(echoed) or echoed in sent_ids:
                problems[7].append(f"{payment}: generated X-Correlation-Id {echoed!r} is not a fresh UUID")
            expected[payment] = echoed
    payment_of = {x: p for p, x in expected.items()}
    our_ids = set(payment_of)

    authorize_event: dict[uuid.UUID, str] = {}
    result_row: dict[uuid.UUID, dict] = {}
    event_payment: dict[str, uuid.UUID] = {}
    for row in outbox:
        payment = uuid.UUID(row["message_key"])
        event_payment[str(row["event_id"])] = payment
        if row["event_type"] == "payment.authorized":
            if payment in authorize_event:
                problems[2].append(f"{payment}: more than one payment.authorized outbox row")
            authorize_event[payment] = str(row["event_id"])
        else:
            if payment in result_row:
                problems[5].append(f"{payment}: more than one result outbox row")
            result_row[payment] = row

    # (1) request_completed, one per payment request, found by its correlation id (it names no payment).
    for payment, x in expected.items():
        lines = [line for line in jar if line.get("event") == "request_completed" and line.get("correlation_id") == x]
        if len(lines) != 1:
            problems[1].append(f"{payment}: {len(lines)} request_completed lines with {x}")
            continue
        line = lines[0]
        got = (line.get("method"), line.get("route"), line.get("status"), line.get("service"), line.get("version"))
        if got != ("POST", "/v1/payments", 201, "ledger-api", GIT_SHA):
            problems[1].append(f"{payment}: request_completed (method, route, status, service, version) = {got}")

    # (2) the authorize event's outbox_published line: X, E, and the record's coordinates.
    coordinates: dict[uuid.UUID, tuple[str, int, int]] = {}
    for payment, x in expected.items():
        event_id = authorize_event.get(payment)
        if event_id is None:
            problems[2].append(f"{payment}: no payment.authorized outbox row")
            continue
        lines = [line for line in jar if line.get("event") == "outbox_published" and line.get("event_id") == event_id]
        if len(lines) != 1:
            problems[2].append(f"{payment}: {len(lines)} outbox_published lines for event {event_id}")
            continue
        line = lines[0]
        if line.get("correlation_id") != x:
            problems[2].append(f"{payment}: outbox_published for {event_id} carries {line.get('correlation_id')!r}, not {x}")
        if (line.get("service"), line.get("version")) != ("ledger-api", GIT_SHA):
            problems[2].append(f"{payment}: outbox_published (service, version) = {(line.get('service'), line.get('version'))}")
        coordinates[payment] = (line.get("topic"), line.get("partition"), line.get("offset"))

    # (3) the Kafka record at those coordinates.
    records = run(
        _records(e2e.kafka.bootstrap_servers, [(p, o) for t, p, o in coordinates.values() if t == TOPIC])
    )
    record_event: dict[tuple[int, int], str] = {}
    for payment, (topic, partition, offset) in coordinates.items():
        x = expected[payment]
        record = records.get((partition, offset)) if topic == TOPIC else None
        if record is None:
            problems[3].append(f"{payment}: no record at {topic}/{partition}/{offset}")
            continue
        headers = [v.decode("utf-8") for k, v in record.headers if k == "correlation_id"]
        envelope = json.loads(record.value)
        record_event[(partition, offset)] = envelope.get("event_id")
        got = (
            record.key.decode("utf-8") if record.key is not None else None,
            headers,
            envelope.get("correlation_id"),
            envelope.get("event_id"),
            envelope.get("data", {}).get("payment_id"),
        )
        want = (str(payment), [x], x, authorize_event[payment], str(payment))
        if got != want:
            problems[3].append(
                f"{payment}: record at {partition}/{offset} (key, header correlation_id, envelope correlation_id, "
                f"event_id, data.payment_id) = {got}, expected {want}"
            )

    # (4) the worker's lines for the record at those coordinates.
    settled_tx: dict[uuid.UUID, object] = {}
    for payment, x in expected.items():
        if payment not in coordinates:
            problems[4].append(f"{payment}: no coordinates to match (see check 2)")
            continue
        topic, partition, offset = coordinates[payment]
        at = {"topic": topic, "partition": partition, "offset": offset}
        called = [
            line for line in worker_lines
            if line.get("event") == "processor_called" and line.get("payment_id") == str(payment)
        ]
        if len(called) != 1:
            problems[4].append(f"{payment}: {len(called)} processor_called lines")
        else:
            got = {k: called[0].get(k) for k in ("correlation_id", "topic", "partition", "offset")}
            if got != {"correlation_id": x, **at}:
                problems[4].append(f"{payment}: processor_called {got}, expected {x} at {at}")
            if record_event.get((partition, offset)) not in (None, authorize_event[payment]):
                problems[4].append(f"{payment}: the record at processor_called's coordinates is another event")
        outcome = "payment_settled" if statuses.get(payment) == "SETTLED" else "payment_released"
        if statuses.get(payment) not in ("SETTLED", "FAILED"):
            problems[4].append(f"{payment}: status {statuses.get(payment)!r}, not terminal")
        done = [
            line for line in worker_lines
            if line.get("event") in ("payment_settled", "payment_released")
            and (line.get("payment_id") == str(payment) or line.get("event_id") == authorize_event[payment])
        ]
        if len(done) != 1:
            problems[4].append(f"{payment}: {len(done)} payment_settled/payment_released lines")
            continue
        line = done[0]
        got = {k: line.get(k) for k in ("event", "event_id", "payment_id", "correlation_id", "topic", "partition", "offset")}
        want = {
            "event": outcome,
            "event_id": authorize_event[payment],
            "payment_id": str(payment),
            "correlation_id": x,
            **at,
        }
        if got != want:
            problems[4].append(f"{payment}: {got['event']} {got}, expected {want}")
        if (line.get("service"), line.get("version")) != ("settlement-worker", GIT_SHA):
            problems[4].append(f"{payment}: {got['event']} (service, version) = {(line.get('service'), line.get('version'))}")
        settled_tx[payment] = line.get("transaction_id")

    # (5) the rows: authorize by kind, reference and id; settle or release by id and the worker's transaction_id.
    for payment, x in expected.items():
        rows = [r for r in transactions if r["reference"] == str(payment)]
        authorize = [r for r in rows if r["kind"] == "PAYMENT_AUTHORIZE"]
        final_kind = "PAYMENT_SETTLE" if statuses.get(payment) == "SETTLED" else "PAYMENT_RELEASE"
        final = [r for r in rows if r["kind"] == final_kind]
        if len(rows) != 2 or len(authorize) != 1 or len(final) != 1:
            problems[5].append(f"{payment}: transactions rows {[(r['kind'], r['correlation_id']) for r in rows]}")
            continue
        if authorize[0]["correlation_id"] != x:
            problems[5].append(f"{payment}: PAYMENT_AUTHORIZE correlation_id {authorize[0]['correlation_id']!r}, not {x}")
        if final[0]["correlation_id"] != x:
            problems[5].append(f"{payment}: {final_kind} correlation_id {final[0]['correlation_id']!r}, not {x}")
        if settled_tx.get(payment) != final[0]["id"]:
            problems[5].append(
                f"{payment}: {final_kind} row id {final[0]['id']}, worker logged transaction_id {settled_tx.get(payment)!r}"
            )
        result = result_row.get(payment)
        result_id = json.loads(result["headers"]).get("correlation_id") if result is not None else None
        if result_id != x:
            problems[5].append(f"{payment}: result outbox row headers correlation_id {result_id!r}, not {x}")

    # (6) one-to-one, over every line, record and row that names one of these payments or events, or carries one of
    # their ids. A line that carries one of the ids and names nothing must be that id's request_completed.
    ids_of: dict[uuid.UUID, set] = defaultdict(set)
    payments_of: dict[str, set] = defaultdict(set)

    def pair(source: str, x, payment) -> None:
        if payment is not None and payment in expected:
            ids_of[payment].add(x)
        if x in our_ids:
            payments_of[x].add(payment)
            if payment is not None and payment != payment_of[x]:
                problems[6].append(f"{source} pairs {x} (payment {payment_of[x]}) with payment {payment}")

    for source, lines in (("ledger-api", jar), ("worker", worker_lines)):
        for line in lines:
            x = line.get("correlation_id")
            named = set()
            if line.get("payment_id") is not None:
                named.add(uuid.UUID(line["payment_id"]))
            if line.get("event_id") in event_payment:
                named.add(event_payment[line["event_id"]])
            ours = {p for p in named if p in expected}
            if not ours and x not in our_ids:
                continue
            label = f"{source} {line.get('event')} line"
            if len(named) > 1:
                problems[6].append(f"{label} names payments {sorted(map(str, named))}")
            if named:
                for payment in named:
                    pair(label, x, payment)
            elif line.get("event") == "request_completed" and line.get("route") == "/v1/payments":
                pair(label, x, payment_of[x])
            else:
                problems[6].append(f"{label} carries {x} (payment {payment_of[x]}) but names no payment: {line}")
    for (partition, offset), record in records.items():
        envelope = json.loads(record.value)
        payment = uuid.UUID(envelope["data"]["payment_id"])
        for k, v in record.headers:
            if k == "correlation_id":
                pair(f"record {partition}/{offset} header", v.decode("utf-8"), payment)
        pair(f"record {partition}/{offset} envelope", envelope.get("correlation_id"), payment)
    for row in transactions:
        pair(f"transactions row {row['id']}", row["correlation_id"], uuid.UUID(row["reference"]))
    for row in outbox:
        pair(f"outbox row {row['event_id']}", json.loads(row["headers"]).get("correlation_id"), uuid.UUID(row["message_key"]))
    for payment, x in expected.items():
        if ids_of[payment] != {x}:
            problems[6].append(f"{payment}: carries ids {sorted(map(str, ids_of[payment]))}, expected only {x}")
        if payments_of[x] != {payment}:
            problems[6].append(f"{x}: maps to payments {sorted(map(str, payments_of[x]))}, expected only {payment}")

    # (7) the generated id passed (1)-(6): no problem names the headerless payment or its id.
    generated = expected[headerless]
    for number in range(1, 7):
        for problem in problems[number]:
            if str(headerless) in problem or (generated and generated in problem):
                problems[7].append(f"check {number} fails for the request without a header: {problem}")
    if not any(r["correlation_id"] == generated and r["kind"] == "PAYMENT_AUTHORIZE" for r in transactions):
        problems[7].append(f"{headerless}: no PAYMENT_AUTHORIZE row carries the generated id {generated!r}")

    released = sum(1 for p in payments if statuses.get(p) == "FAILED")
    assert released == WITH_HEADER // DECLINED_EVERY, f"{released} released payments"
    failed = {n: problems[n] for n in CHECKS if problems[n]}
    assert not failed, "correlation trace broken:\n" + "\n".join(
        f"({n}) {CHECKS[n]}: {len(ps)} problem(s)\n    " + "\n    ".join(ps[:10]) for n, ps in failed.items()
    )
