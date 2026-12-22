"""Builders for the worker's test stacks (D-083, D-084, D-103, D-104, D-138).

Postgres gets its schema from the real ledger-api jar in migrate-only mode; Kafka is a generic
apache/kafka container (testcontainers' Kafka module only knows the Confluent image); ledger-api
runs as the real jar in server mode. Each builder is a context manager, so the integration session
(tests/conftest.py) and the e2e package (tests/e2e/conftest.py) build separate stacks the same way.
"""

import asyncio
import hashlib
import json
import os
import re
import secrets
import shutil
import socket
import subprocess
import tempfile
import threading
import time
import urllib.error
import urllib.request
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

import asyncpg
import pytest
from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from testcontainers.community.postgres import PostgresContainer
from testcontainers.core.container import DockerContainer

from settlement_worker import redis_client
from support.api import ApiClient

REPO = Path(__file__).resolve().parents[4]
LEDGER_API = REPO / "services" / "ledger-api"
ROLES_SCRIPT = REPO / "infra" / "postgres" / "init" / "01-roles.sh"
MIGRATIONS = LEDGER_API / "src" / "main" / "resources" / "db" / "migration"

POSTGRES_IMAGE = "postgres:17.11"  # D-027
KAFKA_IMAGE = "apache/kafka:4.3.1"  # D-027
REDIS_IMAGE = "redis:7.4.11"  # D-027
# Compose's pure-cache flags (D-138).
REDIS_COMMAND = ["redis-server", "--save", "", "--appendonly", "no", "--maxmemory", "256mb", "--maxmemory-policy", "allkeys-lru"]
TOPIC = "ledger.payments.v1"
DLQ_TOPIC = "ledger.payments.dlq.v1"  # D-110: ledger-api owns it; the failure_modes harness creates it

# Test-only credentials for throwaway containers, as in ledger-api's TestcontainersConfiguration.
SUPERUSER_PASSWORD = "test-superuser-password"
OWNER_PASSWORD = "test-owner-password"
APP_PASSWORD = "test-app-password"
WORKER_PASSWORD = "test-worker-password"
PASSWORDS = {"settlement_worker": WORKER_PASSWORD, "ledger_api_app": APP_PASSWORD, "ledger_api_owner": OWNER_PASSWORD}

PACKAGE_HINT = r"run .\mvnw.cmd -q -DskipTests package in services\ledger-api"
MIGRATE_TIMEOUT_SECONDS = 120
HEALTH_TIMEOUT_SECONDS = 120
JCMD_TIMEOUT_SECONDS = 30  # the thread dump taken before a hung ledger-api is killed (D-132)

# The broker's readiness gate (BUG-009): the whole wait, one attempt (admin start + describe_cluster),
# closing an attempt's client, and the container-log fetch for a failed wait's message.
BROKER_READY_TIMEOUT_SECONDS = 90
BROKER_ATTEMPT_TIMEOUT_SECONDS = 5
BROKER_CLOSE_TIMEOUT_SECONDS = 1
DIAGNOSTIC_LOGS_TIMEOUT_SECONDS = 10
REDIS_READY_TIMEOUT_SECONDS = 60


@dataclass(frozen=True)
class Database:
    host: str
    port: int
    name: str = "ledger"
    # The Postgres container, for tests that pause it or exec into it (D-129).
    container_id: str | None = None

    def params(self, role: str) -> dict:
        """asyncpg.connect keyword arguments for a role."""
        return {"host": self.host, "port": self.port, "database": self.name, "user": role, "password": PASSWORDS[role]}


async def _connect_as(database: Database, role: str) -> asyncpg.Connection:
    conn = await asyncpg.connect(**database.params(role))
    try:
        row = await conn.fetchrow("SELECT current_user AS who, rolsuper FROM pg_roles WHERE rolname = current_user")
        assert row["who"] == role, f"current_user is {row['who']}, expected {role}"
        assert row["rolsuper"] is False, f"{role} must not be a superuser"
    except BaseException:
        await conn.close()
        raise
    return conn


@dataclass(frozen=True)
class WorkerDb:
    """Connections as settlement_worker, checked to be that role and not a superuser (D-036)."""

    database: Database

    async def connect(self) -> asyncpg.Connection:
        return await _connect_as(self.database, "settlement_worker")


@dataclass(frozen=True)
class AppDb:
    """Connections as ledger_api_app (D-036), for reading what the API and the worker wrote."""

    database: Database

    async def connect(self) -> asyncpg.Connection:
        return await _connect_as(self.database, "ledger_api_app")


@dataclass(frozen=True)
class Kafka:
    bootstrap_servers: str
    # The broker container, for tests that exec a Kafka CLI tool in it (T9).
    container_id: str | None = None


@dataclass(frozen=True)
class Redis:
    url: str
    container_id: str | None = None


def free_port() -> int:
    return free_ports(1)[0]


def free_ports(count: int) -> list[int]:
    """Different free ports: all are held open until the last one is picked."""
    sockets = [socket.socket(socket.AF_INET, socket.SOCK_STREAM) for _ in range(count)]
    try:
        for s in sockets:
            s.bind(("127.0.0.1", 0))
        return [s.getsockname()[1] for s in sockets]
    finally:
        for s in sockets:
            s.close()


def _host(container) -> str:
    # Windows resolves localhost to ::1 first; the published ports are IPv4.
    host = container.get_container_host_ip()
    return "127.0.0.1" if host == "localhost" else host


def find_jar() -> Path:
    """The ledger-api jar, refused if missing or older than its sources (D-083)."""
    jars = list((LEDGER_API / "target").glob("ledger-api-*.jar"))
    if len(jars) != 1:
        pytest.fail(f"expected one ledger-api jar in {LEDGER_API / 'target'}, found {jars}: {PACKAGE_HINT}")
    jar = jars[0]
    sources = [p for p in (LEDGER_API / "src" / "main").rglob("*") if p.is_file()] + [LEDGER_API / "pom.xml"]
    newest = max(sources, key=lambda p: p.stat().st_mtime)
    if jar.stat().st_mtime < newest.stat().st_mtime:
        pytest.fail(f"{jar.name} is older than {newest.relative_to(REPO)}: {PACKAGE_HINT}")
    return jar


def java() -> str:
    java_home = os.environ.get("JAVA_HOME")
    if java_home:
        candidate = Path(java_home) / "bin" / ("java.exe" if os.name == "nt" else "java")
        if candidate.is_file():
            return str(candidate)
    found = shutil.which("java")
    if not found:
        pytest.fail("java not found (set JAVA_HOME or put Java 21 on PATH)")
    return found


def _jcmd() -> str | None:
    """jcmd from the same JDK as java(), if there is one (a JRE has none)."""
    candidate = Path(java()).with_name("jcmd.exe" if os.name == "nt" else "jcmd")
    return str(candidate) if candidate.is_file() else (shutil.which("jcmd") or None)


def _main_thread(dump: str) -> str:
    """The "main" thread's section of a jcmd Thread.print dump: its header line through the blank line."""
    lines = dump.splitlines()
    for start, line in enumerate(lines):
        if line.startswith('"main"'):
            end = next((i for i in range(start + 1, len(lines)) if not lines[i].strip()), len(lines))
            return "\n".join(lines[start:end])
    return "(no \"main\" thread in the dump)"


def thread_dump(pid: int, path: Path) -> str:
    """Before a hung ledger-api is killed (D-132): jcmd <pid> Thread.print, bounded by
    JCMD_TIMEOUT_SECONDS, written in full to path. Returns a summary for the failure message: the
    main thread's stack and where the full dump is, or why there is none. Never raises."""
    jcmd = _jcmd()
    if jcmd is None:
        return "(no thread dump: jcmd not found next to java or on PATH)"
    try:
        result = subprocess.run(
            [jcmd, str(pid), "Thread.print"], capture_output=True, text=True, timeout=JCMD_TIMEOUT_SECONDS, check=False
        )
    except subprocess.TimeoutExpired:
        return f"(no thread dump: jcmd did not answer within {JCMD_TIMEOUT_SECONDS} s)"
    except OSError as ex:
        return f"(no thread dump: {ex!r})"
    dump = result.stdout + result.stderr
    path.write_text(dump, encoding="utf-8")
    return f"--- main thread (full dump: {path}) ---\n{_main_thread(dump)}"


@contextmanager
def postgres():
    """postgres:17.11 bootstrapped by the same roles script as Compose and ledger-api's tests."""
    container = (
        PostgresContainer(POSTGRES_IMAGE, username="ledger", password=SUPERUSER_PASSWORD, dbname="ledger", driver=None)
        .with_env("LEDGER_API_OWNER_PASSWORD", OWNER_PASSWORD)
        .with_env("LEDGER_API_APP_PASSWORD", APP_PASSWORD)
        .with_env("SETTLEMENT_WORKER_PASSWORD", WORKER_PASSWORD)
        .with_volume_mapping(str(ROLES_SCRIPT), "/docker-entrypoint-initdb.d/01-roles.sh", "ro")
    )
    # start() inside the try: a start whose readiness wait fails still stops the container (BUG-010).
    try:
        container.start()
        yield Database(
            host=_host(container),
            port=int(container.get_exposed_port(5432)),
            container_id=container.get_wrapped_container().id,
        )
    finally:
        container.stop()


@contextmanager
def redis():
    """redis:7.4.11 with Compose's pure-cache flags (D-138), published on 127.0.0.1 only (D-029).

    One per stack: every test Redis belongs to exactly one Postgres, and it must be empty before
    its first test (DBSIZE = 0). Readiness is a PING through redis-py, not a log wait (BUG-009);
    start() is inside the try, so a failed start or wait still stops the container (BUG-010).
    """
    port = free_port()
    container = DockerContainer(REDIS_IMAGE).with_command(REDIS_COMMAND)
    container.ports["6379/tcp"] = ("127.0.0.1", port)
    url = f"redis://127.0.0.1:{port}"
    try:
        container.start()
        keys = asyncio.run(_wait_for_redis(url, time.monotonic() + REDIS_READY_TIMEOUT_SECONDS))
        assert keys == 0, f"test Redis must start empty (D-138), DBSIZE = {keys}"
        yield Redis(url=url, container_id=container.get_wrapped_container().id)
    finally:
        container.stop()


async def _wait_for_redis(url: str, deadline: float) -> int:
    """PING until Redis answers, then DBSIZE."""
    last: Exception | None = None
    while time.monotonic() < deadline:
        client = redis_client.create(url)
        try:
            if await client.ping():
                return await client.dbsize()
        except Exception as ex:  # noqa: BLE001 - not up yet
            last = ex
        finally:
            await client.aclose()
        await asyncio.sleep(0.2)
    raise TimeoutError(f"Redis at {url} not ready after {REDIS_READY_TIMEOUT_SECONDS} s: {last!r}")


def _jdbc_url(database: Database) -> str:
    return f"jdbc:postgresql://{database.host}:{database.port}/{database.name}"


def jar_env() -> dict:
    return dict(os.environ, LEDGER_API_APP_PASSWORD=APP_PASSWORD, LEDGER_API_OWNER_PASSWORD=OWNER_PASSWORD)


def _highest_migration() -> int:
    versions = [int(m.group(1)) for p in MIGRATIONS.glob("V*.sql") if (m := re.match(r"V(\d+)__", p.name))]
    assert versions, f"no V*.sql files under {MIGRATIONS}"
    return max(versions)


async def _latest_applied(database: Database) -> str | None:
    conn = await asyncpg.connect(**database.params("ledger_api_owner"))
    try:
        return await conn.fetchval(
            "SELECT version FROM flyway_schema_history WHERE success AND version IS NOT NULL "
            "ORDER BY installed_rank DESC LIMIT 1"
        )
    finally:
        await conn.close()


def migrate_command(database: Database, jar: Path) -> list[str]:
    return [java(), "-jar", str(jar), "--ledger.migrate-only=true", f"--spring.datasource.url={_jdbc_url(database)}"]


def migrate(database: Database, jar: Path) -> None:
    """The Flyway-built schema: the jar in migrate-only mode must exit 0 (D-083). If it doesn't exit
    within MIGRATE_TIMEOUT_SECONDS, a thread dump is taken before it is killed (D-132)."""
    process = subprocess.Popen(
        migrate_command(database, jar), env=jar_env(), stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True
    )
    try:
        output, _ = process.communicate(timeout=MIGRATE_TIMEOUT_SECONDS)
    except subprocess.TimeoutExpired:
        dump = thread_dump(process.pid, Path(tempfile.mkdtemp(prefix="ledger-api-migrate-")) / "ledger-api-threads.txt")
        process.kill()
        output, _ = process.communicate(timeout=30)
        pytest.fail(f"migrate-only run did not exit within {MIGRATE_TIMEOUT_SECONDS} s:\n{(output or '')[-4000:]}\n{dump}")
    if process.returncode != 0:
        pytest.fail(f"migrate-only run exited {process.returncode}:\n{output[-4000:]}")
    latest = asyncio.run(_latest_applied(database))
    expected = _highest_migration()
    assert latest == str(expected), f"flyway_schema_history is at {latest}, highest migration file is V{expected}"


async def _wait_for_broker(bootstrap: str, deadline: float) -> None:
    """The broker's only readiness gate (BUG-009): an admin client's describe_cluster at the advertised
    address, retried until deadline (a time.monotonic() value). Each attempt is bounded by
    min(BROKER_ATTEMPT_TIMEOUT_SECONDS, the time left) and its client's close by
    BROKER_CLOSE_TIMEOUT_SECONDS, so the wait ends by the deadline plus at most that close. It never
    reads container logs. TimeoutError names the last attempt's error."""
    last_error = "no attempt made"
    while (remaining := deadline - time.monotonic()) > 0:
        bound = min(BROKER_ATTEMPT_TIMEOUT_SECONDS, remaining)
        admin = AIOKafkaAdminClient(bootstrap_servers=bootstrap, request_timeout_ms=BROKER_ATTEMPT_TIMEOUT_SECONDS * 1000)
        try:
            async with asyncio.timeout(bound) as attempt:
                await admin.start()
                await admin.describe_cluster()
            return
        except Exception as ex:  # noqa: BLE001 - retried until the deadline
            expired = isinstance(ex, TimeoutError) and attempt.expired()
            last_error = f"attempt not answered within {bound:.1f} s" if expired else repr(ex)
        finally:
            try:
                async with asyncio.timeout(BROKER_CLOSE_TIMEOUT_SECONDS):
                    await admin.close()
            except Exception:  # noqa: BLE001 - a client that never connected; the wait goes on
                pass
        await asyncio.sleep(max(0.0, min(0.5, deadline - time.monotonic())))
    raise TimeoutError(f"Kafka at {bootstrap} not ready by the deadline; last error: {last_error}")


def _with_container_logs(message: str, container: DockerContainer) -> str:
    """message plus the container's last log lines, fetched on a daemon thread bounded by
    DIAGNOSTIC_LOGS_TIMEOUT_SECONDS: a Docker logs call can block (BUG-009). If it doesn't answer in
    time, or fails, message is returned without the logs, saying why. The thread never raises: it may
    outlive this call."""
    result: dict[str, str] = {}

    def fetch() -> None:
        try:
            stdout, stderr = container.get_logs()
            result["logs"] = (stdout + stderr).decode("utf-8", errors="replace")[-4000:]
        except Exception as ex:  # noqa: BLE001 - reported in the message; the wait's error is what matters
            result["error"] = repr(ex)

    reader = threading.Thread(target=fetch, daemon=True)
    reader.start()
    reader.join(DIAGNOSTIC_LOGS_TIMEOUT_SECONDS)
    if "logs" in result:
        return f"{message}\n--- container logs (last 4000 characters) ---\n{result['logs']}"
    if "error" in result:
        return f"{message} (container logs not fetched: {result['error']})"
    return f"{message} (container logs not fetched: no answer from Docker within {DIAGNOSTIC_LOGS_TIMEOUT_SECONDS} s)"


async def topic_partitions(bootstrap: str, topic: str) -> set[int] | None:
    """The topic's partition numbers from the broker's metadata, or None if it doesn't exist.

    The admin client, not a consumer: AIOKafkaConsumer.topics() fetches metadata without updating
    the client's cluster view, so partitions_for_topic() stays None for an unsubscribed topic.
    """
    admin = AIOKafkaAdminClient(bootstrap_servers=bootstrap)
    await admin.start()
    try:
        described = await admin.describe_topics([topic])
    finally:
        await admin.close()
    entry = next((t for t in described if t["topic"] == topic), None)
    if entry is None or entry["error_code"] != 0:
        return None
    return {p["partition"] for p in entry["partitions"]}


async def create_topics(bootstrap: str, topics: dict[str, tuple[int, dict[str, str]]]) -> None:
    """Creates topics as their owner would (D-080, D-110), for stacks where the relay is off:
    name -> (partitions, topic configs). Replication factor 1, as in dev."""
    admin = AIOKafkaAdminClient(bootstrap_servers=bootstrap)
    await admin.start()
    try:
        await admin.create_topics(
            [NewTopic(name, num_partitions=n, replication_factor=1, topic_configs=configs) for name, (n, configs) in topics.items()]
        )
    finally:
        await admin.close()


def wait_for_topics(bootstrap: str, expected: dict[str, set[int]], timeout: float = 60) -> None:
    """Until each topic has exactly the expected partitions: the relay creates both topics itself (D-080, D-110).
    Moved unchanged from tests/reconciliation/conftest.py (T9), so every relay-on stack waits the same way."""
    deadline = time.monotonic() + timeout
    found: dict = {}
    while time.monotonic() < deadline:
        found = {topic: asyncio.run(topic_partitions(bootstrap, topic)) for topic in expected}
        if found == expected:
            return
        time.sleep(0.25)
    raise AssertionError(f"the relay did not create {expected} within {timeout} s: {found}")


@contextmanager
def kafka():
    """apache/kafka:4.3.1, single-node KRaft, auto-create off, mirroring Compose (D-080, D-084).

    The broker listens on the same port number inside the container as it is published on
    (127.0.0.1 only), so the advertised address 127.0.0.1:P works from the host and inside the
    container alike, without rewriting a start script.
    """
    port = free_port()
    container = DockerContainer(KAFKA_IMAGE)
    for key, value in {
        "CLUSTER_ID": "LpxVmGQZTpuBR9TtWL2B8Q",
        "KAFKA_NODE_ID": "1",
        "KAFKA_PROCESS_ROLES": "broker,controller",
        "KAFKA_CONTROLLER_QUORUM_VOTERS": "1@localhost:9093",
        "KAFKA_LISTENERS": f"PLAINTEXT://0.0.0.0:{port},CONTROLLER://0.0.0.0:9093",
        "KAFKA_ADVERTISED_LISTENERS": f"PLAINTEXT://127.0.0.1:{port}",
        "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP": "PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT",
        "KAFKA_INTER_BROKER_LISTENER_NAME": "PLAINTEXT",
        "KAFKA_CONTROLLER_LISTENER_NAMES": "CONTROLLER",
        "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR": "1",
        "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR": "1",
        "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR": "1",
        "KAFKA_SHARE_COORDINATOR_STATE_TOPIC_REPLICATION_FACTOR": "1",
        "KAFKA_SHARE_COORDINATOR_STATE_TOPIC_MIN_ISR": "1",
        "KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS": "0",  # every group's first join, T8-T11 (D-085)
        # A crashed member's partitions move only when its session expires; the default minimum
        # (6000 ms) would make every crash iteration wait that long (D-085).
        "KAFKA_GROUP_MIN_SESSION_TIMEOUT_MS": "1000",
        "KAFKA_NUM_PARTITIONS": "1",
        "KAFKA_AUTO_CREATE_TOPICS_ENABLE": "false",
    }.items():
        container.with_env(key, value)
    # with_bind_ports only takes a host port (binding 0.0.0.0); docker-py accepts (ip, port).
    container.ports[f"{port}/tcp"] = ("127.0.0.1", port)
    # No log-message wait: its Docker logs calls can block past its timeout and return stale logs
    # (BUG-009). _wait_for_broker is the only readiness gate. start() is inside the try, so a failed
    # start or wait still stops the container (BUG-010).
    try:
        container.start()
        bootstrap = f"127.0.0.1:{port}"
        try:
            asyncio.run(_wait_for_broker(bootstrap, time.monotonic() + BROKER_READY_TIMEOUT_SECONDS))
        except TimeoutError as ex:
            raise TimeoutError(_with_container_logs(str(ex), container)) from ex
        yield Kafka(bootstrap_servers=bootstrap, container_id=container.get_wrapped_container().id)
    finally:
        container.stop()


def _wait_for_health(management_url: str, process: subprocess.Popen, log_path: Path, *, deadline: float) -> None:
    """Until /actuator/health is UP on the management port (D-160), which opens after the main port. On a
    timeout, a thread dump is taken before the caller kills the process (D-132), so an unknown hang shows
    where it stopped."""
    while time.monotonic() < deadline:
        if process.poll() is not None:
            pytest.fail(f"ledger-api exited {process.returncode}:\n{log_path.read_text(errors='replace')[-4000:]}")
        try:
            with urllib.request.urlopen(management_url + "/actuator/health", timeout=2) as response:
                if json.loads(response.read()).get("status") == "UP":
                    return
        except (urllib.error.URLError, ConnectionError, TimeoutError):
            pass
        time.sleep(0.25)
    dump = thread_dump(process.pid, log_path.with_name("ledger-api-threads.txt"))
    pytest.fail(f"ledger-api not healthy at {management_url}:\n{log_path.read_text(errors='replace')[-4000:]}\n{dump}")


def server_command(
    database: Database,
    jar: Path,
    port: int,
    management_port: int,
    key_hash: str,
    relay_bootstrap: str | None = None,
    redis_url: str | None = None,
    extra_args: list[str] | None = None,
) -> list[str]:
    command = [
        java(),
        "-jar",
        str(jar),
        "--server.address=127.0.0.1",
        f"--server.port={port}",
        f"--management.server.port={management_port}",
        f"--spring.datasource.url={_jdbc_url(database)}",
        f"--ledger.api-keys.{key_hash}=worker-tests",
    ]
    # Main config turns both caches on; a test API never talks to the dev Redis (D-138), so both stay
    # off unless the caller brings its own Redis.
    if redis_url is None:
        command += ["--ledger.cache.idempotency.enabled=false", "--ledger.cache.balance.enabled=false"]
    else:
        command += [
            "--ledger.cache.idempotency.enabled=true",
            "--ledger.cache.balance.enabled=true",
            f"--ledger.redis.url={redis_url}",
        ]
    if relay_bootstrap is None:
        command += ["--ledger.outbox.relay.enabled=false", "--ledger.outbox.relay.scheduled=false"]
    else:
        command += [
            "--ledger.outbox.relay.enabled=true",
            "--ledger.outbox.relay.scheduled=true",
            "--ledger.outbox.relay.poll-interval=200ms",
            f"--ledger.outbox.relay.bootstrap-servers={relay_bootstrap}",
        ]
    # Last, so a caller's argument wins (e.g. T9's --ledger.cache.balance.ttl=10m).
    command += extra_args or []
    return command


@contextmanager
def ledger_api(
    database: Database,
    jar: Path,
    log_dir: Path,
    *,
    relay_bootstrap: str | None = None,
    redis_url: str | None = None,
    extra_args: list[str] | None = None,
    env: dict[str, str] | None = None,
):
    """The jar in server mode on 127.0.0.1 with one test API key (D-103).

    relay_bootstrap None: the outbox relay is off. Otherwise it runs on its 200 ms schedule against
    that broker (D-104). redis_url None: both Redis caches are off; otherwise they use that Redis,
    which must belong to this stack's database alone (D-138). extra_args are appended to the command
    line last. env, when given, is applied over jar_env() (e.g. the e2e stack's GIT_SHA, D-172). Only the
    key's SHA-256 reaches the jar
    (D-049); the key itself stays in this process and is never printed. The jar's output goes to a
    file, shown only on failure.
    """
    port, management_port = free_ports(2)
    api_key = secrets.token_urlsafe(24)
    key_hash = hashlib.sha256(api_key.encode("utf-8")).hexdigest()
    log_path = log_dir / "ledger-api.log"
    command = server_command(database, jar, port, management_port, key_hash, relay_bootstrap, redis_url, extra_args)
    with open(log_path, "wb") as log:
        process = subprocess.Popen(command, env={**jar_env(), **(env or {})}, stdout=log, stderr=subprocess.STDOUT)
    base_url = f"http://127.0.0.1:{port}"
    try:
        _wait_for_health(
            f"http://127.0.0.1:{management_port}",
            process,
            log_path,
            deadline=time.monotonic() + HEALTH_TIMEOUT_SECONDS,
        )
        yield ApiClient(base_url, api_key)
    finally:
        process.terminate()
        try:
            process.wait(timeout=30)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=30)
