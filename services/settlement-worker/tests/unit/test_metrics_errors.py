"""The metrics server's failed requests, by kind (D-178). Through a real server and a real worker:
tests/integration/test_worker_stdlib_logging.py."""

import logging
import socketserver

import pytest

from settlement_worker import metrics


@pytest.fixture
def server():
    started = metrics.start("127.0.0.1", 0)
    yield started.server
    started.close(5)


@pytest.mark.parametrize(
    "ex, level",
    [
        (ConnectionResetError("reset"), logging.DEBUG),
        (BrokenPipeError("pipe"), logging.DEBUG),
        (ConnectionAbortedError("aborted"), logging.DEBUG),
        (ValueError("bad"), logging.WARNING),
    ],
)
def test_a_client_disconnect_is_debug_and_the_rest_warning(server, caplog, capsys, ex, level):
    caplog.set_level(logging.DEBUG, logger=metrics.__name__)
    try:
        raise ex
    except Exception:  # noqa: BLE001 - socketserver calls handle_error from its except block
        server.handle_error(None, ("127.0.0.1", 1))
    [record] = [r for r in caplog.records if r.name == metrics.__name__]
    assert (record.levelno, record.exc_info[1]) == (level, ex)
    assert capsys.readouterr().err == ""


def test_only_this_server_is_changed(server):
    assert "handle_error" in vars(server)
    assert type(server).handle_error is socketserver.BaseServer.handle_error
