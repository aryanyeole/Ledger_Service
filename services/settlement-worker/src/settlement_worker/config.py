"""The worker's configuration, from the environment (D-081, D-085, D-091, D-108, D-109, D-111, D-112, D-113,
D-114, D-125, D-129, D-137, D-144, D-148, D-152, D-159, D-180, D-187).

Names follow .env.example where it has them. Anything invalid is a ConfigError, and the worker
refuses to start (exit 2). The password is never part of an error message or the repr.
"""

import ipaddress
import os
import re
import urllib.parse
import uuid
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import timedelta

AFTER_PROCESSOR_BEFORE_DB = "AFTER_PROCESSOR_BEFORE_DB"
AFTER_DB_BEFORE_OFFSET = "AFTER_DB_BEFORE_OFFSET"
# Not a crash: raises a plain RuntimeError inside the settle transaction on every attempt (D-125).
RAISE_BEFORE_COMMIT = "RAISE_BEFORE_COMMIT"
# Not a crash: the first two offset commits of the payment's record fail, then commits are real (D-129).
FAIL_OFFSET_COMMIT = "FAIL_OFFSET_COMMIT"
# A crash after the settle transaction commits and before the balance invalidation (D-148), whether or not
# Redis is configured: it marks the place, not the call (D-152).
AFTER_DB_BEFORE_INVALIDATION = "AFTER_DB_BEFORE_INVALIDATION"
# Not an os._exit: the consumer loop raises CancelledError before it processes the payment's record, so the
# exception escapes consumer.run() and reaches the entrypoint's guard (D-159).
ESCAPE_RUN = "ESCAPE_RUN"
FAULT_POINTS = (
    AFTER_PROCESSOR_BEFORE_DB,
    AFTER_DB_BEFORE_OFFSET,
    RAISE_BEFORE_COMMIT,
    FAIL_OFFSET_COMMIT,
    AFTER_DB_BEFORE_INVALIDATION,
    ESCAPE_RUN,
)

# worker_started.balance_invalidation (D-152).
INVALIDATION_ON = "on"
INVALIDATION_OFF = "off"
INVALIDATION_NO_REDIS = "no_redis"

# The every-tick range's margin below RECONCILE_INTERVAL_MS (D-187, BUG-031): the holder's next lease attempt must
# reach Redis this long after its own lease expired, whatever the clocks.
LEASE_MARGIN_MS = 1000

_TOPIC_NAME = re.compile(r"[a-zA-Z0-9._-]{1,249}")
# Labels of 1-63 characters: Python's IDNA encoder raises a plain UnicodeError on an empty or longer one. "_" is
# there for container names.
_HOST_NAME = re.compile(r"[a-zA-Z0-9_-]{1,63}(\.[a-zA-Z0-9_-]{1,63})*\.?")
_UUID = re.compile(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}")


class ConfigError(ValueError):
    pass


def _is_host_name(host: str) -> bool:
    """A host name or an IPv4 address (D-180)."""
    return _HOST_NAME.fullmatch(host) is not None


def _is_ipv6(host: str) -> bool:
    """An IPv6 address without brackets. No zone id: ipaddress accepts any text there, "%a..b" included, and the
    IDNA encoder sees it too."""
    try:
        return ipaddress.IPv6Address(host).scope_id is None
    except ValueError:
        return False


REDIS_DEFAULT_PORT = 6379


def redis_address(url: str) -> tuple[str, int]:
    """REDIS_URL -> (host, port) under ledger-api's rule for ledger.redis.url (D-137): redis://host[:port], port
    1-65535, no user info, an empty path or /0 (both services address database 0), no query or fragment; the host
    under D-180's rule. The message names the rule that failed and never echoes the URL, so a password typed into
    it can't reach a log."""
    raw = url.strip()
    try:
        parts = urllib.parse.urlsplit(raw)
        port = parts.port
    except ValueError:
        raise ConfigError("REDIS_URL is not a valid URL (redis://host[:port])") from None
    if parts.scheme != "redis":
        raise ConfigError("REDIS_URL must use the redis:// scheme")
    if "@" in parts.netloc:
        raise ConfigError("REDIS_URL must not contain user info")
    if not parts.hostname:
        raise ConfigError("REDIS_URL must name a host (redis://host[:port])")
    if not _is_host_name(parts.hostname) and not _is_ipv6(parts.hostname):
        raise ConfigError("REDIS_URL has an invalid host")
    if port is not None and not 1 <= port <= 65535:
        raise ConfigError("REDIS_URL port must be 1-65535")
    if parts.path not in ("", "/0"):
        raise ConfigError("REDIS_URL must address database 0 (an empty path or /0)")
    if parts.query or parts.fragment or "?" in raw or "#" in raw:
        raise ConfigError("REDIS_URL must not have a query or fragment")
    return parts.hostname, REDIS_DEFAULT_PORT if port is None else port


def _check_bootstrap_servers(servers: str) -> None:
    """KAFKA_BOOTSTRAP_SERVERS (D-180): a comma-separated list of host:port, port 1-65535, no scheme or user info;
    an IPv6 host is in brackets. Like redis_address, the message names the rule and never echoes the value."""
    for entry in servers.split(","):
        host, _, port = entry.strip().rpartition(":")
        if not entry.strip():
            rule = "has an empty entry"
        elif "://" in entry:
            rule = "must not have a scheme"
        elif "@" in entry:
            rule = "must not contain user info"
        elif ":" not in entry or not re.fullmatch(r"[0-9]+", port):
            rule = "entries must be host:port"
        elif len(port) > 5 or not 1 <= int(port) <= 65535:
            rule = "port must be 1-65535"
        elif not (_is_ipv6(host[1:-1]) if host.startswith("[") and host.endswith("]") else _is_host_name(host)):
            rule = "has an invalid host"
        else:
            continue
        raise ConfigError(f"KAFKA_BOOTSTRAP_SERVERS {rule}")


@dataclass(frozen=True)
class Config:
    postgres_host: str
    postgres_port: int
    postgres_db: str
    worker_password: str = field(repr=False)
    bootstrap_servers: str
    topic: str
    consumer_group: str
    session_timeout_ms: int
    heartbeat_interval_ms: int
    lock_timeout: timedelta
    fault_point: str | None
    fault_payment_id: uuid.UUID | None
    stop_on_stdin_eof: bool
    metrics_host: str
    metrics_port: int
    retry_base_ms: int
    retry_max_ms: int
    max_attempts: int
    retry_jitter: bool
    db_command_timeout_ms: int
    max_poll_interval_ms: int
    dlq_topic: str
    dlq_timeout_ms: int
    processor_timeout_ms: int
    processor_outage: bool
    reconcile_interval_ms: int | None
    reconcile_statement_timeout_ms: int
    # Redis (D-137): None when REDIS_URL is unset, so the worker has no Redis client.
    redis_url: str | None
    # WORKER_BALANCE_INVALIDATION (D-142, D-152): False only for the benchmark's TTL-only mode (D-146).
    balance_invalidation: bool = True
    # RECONCILE_LOCK_TTL_MS (D-144): set only while the lease is active, else None (never parsed then).
    reconcile_lock_ttl_ms: int | None = None

    @property
    def reconcile_lease(self) -> bool:
        """The reconciliation lease is active: a Redis client exists and reconciliation is on (D-144)."""
        return self.redis_url is not None and self.reconcile_interval_ms is not None

    @property
    def fault_armed(self) -> bool:
        return self.fault_point is not None

    @property
    def balance_invalidation_status(self) -> str:
        """worker_started.balance_invalidation: no_redis without REDIS_URL, else on or off (D-152)."""
        if self.redis_url is None:
            return INVALIDATION_NO_REDIS
        return INVALIDATION_ON if self.balance_invalidation else INVALIDATION_OFF

    @property
    def invalidates(self) -> bool:
        """A Redis client exists and invalidation is on: every committed settle invalidates (D-148)."""
        return self.balance_invalidation_status == INVALIDATION_ON

    def db_params(self) -> dict:
        return {
            "host": self.postgres_host,
            "port": self.postgres_port,
            "database": self.postgres_db,
            "user": "settlement_worker",
            "password": self.worker_password,
        }

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> "Config":
        env = os.environ if env is None else env

        def text(name: str, default: str | None = None) -> str:
            value = env.get(name, default)
            if value is None or not value.strip():
                raise ConfigError(f"{name} is required")
            return value.strip()

        def host(name: str, default: str) -> str:
            """A host with no port (D-180); the message never echoes the value."""
            value = text(name, default)
            if not _is_host_name(value) and not _is_ipv6(value):
                raise ConfigError(f"{name} must be a host name or an IP address")
            return value

        def integer(name: str, default: str, low: int, high: int) -> int:
            """The message shows the value only if it parsed, never other text (D-180). At most 20 digits: int()
            itself raises a plain ValueError above 4300."""
            raw = text(name, default)
            rule = f"{name} must be an integer from {low} to {high}"
            if not re.fullmatch(r"-?[0-9]{1,20}", raw):
                raise ConfigError(rule)
            value = int(raw)
            if not low <= value <= high:
                raise ConfigError(f"{rule}, was {value}")
            return value

        password = env.get("SETTLEMENT_WORKER_PASSWORD")
        if not password:
            raise ConfigError("SETTLEMENT_WORKER_PASSWORD is required")
        session = integer("WORKER_SESSION_TIMEOUT_MS", "10000", 1000, 3_600_000)
        heartbeat = integer("WORKER_HEARTBEAT_INTERVAL_MS", "3000", 100, 3_600_000)
        if heartbeat >= session:
            raise ConfigError(
                f"WORKER_HEARTBEAT_INTERVAL_MS ({heartbeat}) must be below WORKER_SESSION_TIMEOUT_MS ({session})"
            )

        fault_point = env.get("FAULT_POINT") or None
        fault_payment = env.get("FAULT_PAYMENT_ID") or None
        if fault_point is not None and fault_point not in FAULT_POINTS:
            raise ConfigError(f"FAULT_POINT must be one of {', '.join(FAULT_POINTS)}, was {fault_point!r}")
        if fault_point is not None and fault_payment is None:
            raise ConfigError("FAULT_POINT is set but FAULT_PAYMENT_ID is not")
        if fault_payment is not None and fault_point is None:
            raise ConfigError("FAULT_PAYMENT_ID is set but FAULT_POINT is not")
        if fault_payment is not None and not _UUID.fullmatch(fault_payment):
            raise ConfigError(f"FAULT_PAYMENT_ID must be a canonical UUID, was {fault_payment!r}")

        stop_on_eof = env.get("WORKER_STOP_ON_STDIN_EOF", "")
        if stop_on_eof not in ("", "0", "1"):
            raise ConfigError(f"WORKER_STOP_ON_STDIN_EOF must be 0 or 1, was {stop_on_eof!r}")

        # Retry in place (D-108): integer milliseconds, cap >= base.
        retry_base = integer("WORKER_RETRY_BASE_MS", "200", 1, 3_600_000)
        retry_max = integer("WORKER_RETRY_MAX_MS", "30000", 1, 3_600_000)
        if retry_max < retry_base:
            raise ConfigError(f"WORKER_RETRY_MAX_MS ({retry_max}) must be at least WORKER_RETRY_BASE_MS ({retry_base})")
        # Every DB call, BEGIN/COMMIT/ROLLBACK included, and connect (D-109). Above lock_timeout, so a
        # lock wait ends as 55P03 on a live connection, not as a client timeout.
        lock_timeout_ms = integer("WORKER_LOCK_TIMEOUT_MS", "5000", 1, 2_147_483_647)
        command_timeout_ms = integer("WORKER_DB_COMMAND_TIMEOUT_MS", "10000", 1, 3_600_000)
        if command_timeout_ms <= lock_timeout_ms:
            raise ConfigError(
                f"WORKER_DB_COMMAND_TIMEOUT_MS ({command_timeout_ms}) must be greater than "
                f"WORKER_LOCK_TIMEOUT_MS ({lock_timeout_ms})"
            )
        jitter = env.get("WORKER_RETRY_JITTER", "1")
        bootstrap_servers = text("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
        _check_bootstrap_servers(bootstrap_servers)
        # Dead letters (D-111): Kafka's topic naming rule, and never the topic being consumed.
        topic = text("LEDGER_PAYMENTS_TOPIC", "ledger.payments.v1")
        dlq_topic = text("WORKER_DLQ_TOPIC", "ledger.payments.dlq.v1")
        if not _TOPIC_NAME.fullmatch(dlq_topic) or dlq_topic in (".", ".."):
            raise ConfigError(
                f"WORKER_DLQ_TOPIC must be 1-249 characters of [a-zA-Z0-9._-], not '.' or '..', was {dlq_topic!r}"
            )
        if dlq_topic == topic:
            raise ConfigError(f"WORKER_DLQ_TOPIC must differ from LEDGER_PAYMENTS_TOPIC, both were {topic!r}")
        if jitter not in ("0", "1"):
            raise ConfigError(f"WORKER_RETRY_JITTER must be 0 or 1, was {jitter!r}")
        # The fake processor's outage (D-112): every call unavailable; announced like an armed fault.
        outage = env.get("FAKE_PROCESSOR_OUTAGE", "")
        if outage not in ("", "0", "1"):
            raise ConfigError(f"FAKE_PROCESSOR_OUTAGE must be 0 or 1, was {outage!r}")
        # Reconciliation (D-114): unset or empty disables it; integer ms, never a float (D-093).
        reconcile_interval = None
        if (env.get("RECONCILE_INTERVAL_MS") or "").strip():
            reconcile_interval = integer("RECONCILE_INTERVAL_MS", "", 100, 86_400_000)
        # Redis (D-137): unset or empty means no client; anything set must pass the URL rule.
        redis_url = (env.get("REDIS_URL") or "").strip() or None
        if redis_url is not None:
            redis_address(redis_url)
        # Balance invalidation (D-142, D-152): 0 is the benchmark's TTL-only mode, announced like an armed fault.
        invalidation = env.get("WORKER_BALANCE_INVALIDATION", "1")
        if invalidation not in ("0", "1"):
            raise ConfigError(f"WORKER_BALANCE_INVALIDATION must be 0 or 1, was {invalidation!r}")
        # Reconciliation lease (D-144): only while it's active (REDIS_URL and RECONCILE_INTERVAL_MS both set) is
        # RECONCILE_LOCK_TTL_MS read, defaulting to interval x 11 // 12 (D-187), and it must outlive a run that the
        # DB timeouts cut off: connect (command timeout) + statement + client slack (command timeout, D-114).
        # Inactive, it's ignored.
        lock_ttl = None
        reconcile_statement_timeout = integer("RECONCILE_STATEMENT_TIMEOUT_MS", "30000", 1, 600_000)
        if redis_url is not None and reconcile_interval is not None:
            lock_ttl = integer("RECONCILE_LOCK_TTL_MS", str(reconcile_interval * 11 // 12), 1, 86_400_000)
            needed = 2 * command_timeout_ms + reconcile_statement_timeout
            if lock_ttl < needed:
                raise ConfigError(
                    f"RECONCILE_LOCK_TTL_MS ({lock_ttl}) must be at least 2 x WORKER_DB_COMMAND_TIMEOUT_MS "
                    f"({command_timeout_ms}) + RECONCILE_STATEMENT_TIMEOUT_MS ({reconcile_statement_timeout}) = {needed}"
                )
            # D-187 (BUG-031): every-tick (the holder's next attempt always comes after its own lease expired) or
            # lease-paced (the lease sets the pace); in between, the holder races its own lease's expiry.
            every_tick_max = reconcile_interval - LEASE_MARGIN_MS
            lease_paced_min = 2 * reconcile_interval
            if every_tick_max < lock_ttl < lease_paced_min:
                raise ConfigError(
                    f"RECONCILE_LOCK_TTL_MS ({lock_ttl}) must be at most RECONCILE_INTERVAL_MS ({reconcile_interval}) "
                    f"- {LEASE_MARGIN_MS} = {every_tick_max} (every tick) or at least 2 x RECONCILE_INTERVAL_MS = "
                    f"{lease_paced_min} (lease-paced); in between, the holder races its own lease's expiry"
                )

        return cls(
            postgres_host=host("POSTGRES_HOST", "localhost"),
            postgres_port=integer("POSTGRES_PORT", "5433", 1, 65535),
            postgres_db=text("POSTGRES_DB", "ledger"),
            worker_password=password,
            bootstrap_servers=bootstrap_servers,
            topic=topic,
            consumer_group=text("WORKER_CONSUMER_GROUP", "settlement-worker"),
            session_timeout_ms=session,
            heartbeat_interval_ms=heartbeat,
            lock_timeout=timedelta(milliseconds=lock_timeout_ms),
            fault_point=fault_point,
            fault_payment_id=uuid.UUID(fault_payment) if fault_payment else None,
            stop_on_stdin_eof=stop_on_eof == "1",
            # /metrics (D-113): loopback by default (D-029); port 0 binds any free port, which the
            # tests use and read back from metrics_listening.
            metrics_host=host("WORKER_METRICS_HOST", "127.0.0.1"),
            metrics_port=integer("WORKER_METRICS_PORT", "8000", 0, 65535),
            retry_base_ms=retry_base,
            retry_max_ms=retry_max,
            max_attempts=integer("WORKER_MAX_ATTEMPTS", "5", 1, 1000),
            retry_jitter=jitter == "1",
            db_command_timeout_ms=command_timeout_ms,
            # aiokafka passes it to the broker as the int32 rebalance timeout; it doesn't validate it.
            max_poll_interval_ms=integer("WORKER_MAX_POLL_INTERVAL_MS", "300000", 1, 2_147_483_647),
            dlq_topic=dlq_topic,
            dlq_timeout_ms=integer("WORKER_DLQ_TIMEOUT_MS", "10000", 1, 600_000),
            # The deadline on each processor call (D-112).
            processor_timeout_ms=integer("WORKER_PROCESSOR_TIMEOUT_MS", "2000", 1, 60_000),
            processor_outage=outage == "1",
            reconcile_interval_ms=reconcile_interval,
            reconcile_statement_timeout_ms=reconcile_statement_timeout,
            redis_url=redis_url,
            balance_invalidation=invalidation == "1",
            reconcile_lock_ttl_ms=lock_ttl,
        )
