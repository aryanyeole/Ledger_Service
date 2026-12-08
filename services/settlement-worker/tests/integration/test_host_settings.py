"""Every worker setting that takes a host, a port or a URL (D-180): a malformed value is configuration. A real worker
process with a reachable database exits 2 before anything is opened, with config_invalid, naming the variable, as its
only line (BUG-022, BUG-023). test_config.py has the full lists of accepted and rejected values."""

import pytest

from support.worker_process import start_worker


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("POSTGRES_HOST", "a..invalid"),
        ("POSTGRES_HOST", "user:secret@db.invalid"),
        ("POSTGRES_PORT", "0"),
        ("WORKER_METRICS_HOST", "a..invalid"),
        ("WORKER_METRICS_HOST", "http://user:secret@metrics.invalid"),
        ("WORKER_METRICS_PORT", "65536"),
        ("WORKER_METRICS_PORT", "secret-not-a-port"),
        pytest.param("WORKER_METRICS_PORT", "9" * 5000, id="WORKER_METRICS_PORT-5000-digits"),
        ("REDIS_URL", "redis://a..invalid:6379"),
        ("REDIS_URL", "redis://user:secret@redis.invalid:6379"),
        ("KAFKA_BOOTSTRAP_SERVERS", "a..invalid:9092"),
        ("KAFKA_BOOTSTRAP_SERVERS", "[::1%a..b]:9"),
    ],
)
def test_a_malformed_value_is_config_invalid(migrated_db, tmp_path, name, value):
    with start_worker(
        database=migrated_db, bootstrap_servers="127.0.0.1:9", group="host-settings", log_dir=tmp_path,
        extra_env={name: value},
    ) as w:
        assert w.wait_exit(60) == 2, w.diagnostics()
    [line] = w.lines()
    assert line["event"] == "config_invalid" and line["error"].startswith(f"{name} "), line
    assert w.stderr_path.read_text(encoding="utf-8") == ""
    assert "secret" not in w.stdout_path.read_text(encoding="utf-8")
    if value not in ("0", "65536"):  # an integer setting's range error does show the value
        assert value not in line["error"]
