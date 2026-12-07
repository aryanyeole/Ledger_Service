"""An exception that escapes the real consumer loop is explained on stdout (D-159): FAULT_POINT=ESCAPE_RUN
raises CancelledError outside record processing, so the D-107 classifier never sees it."""

from support.failure_kit import assert_not_past, committed, dedup_rows, fresh_group, funded_pair, postings, status, worker


def test_an_exception_escaping_the_loop_is_logged_and_exits_1(fm):
    group = fresh_group(fm, "escape-run")
    customer, merchant = funded_pair(fm)
    payment = fm.api.authorize(customer, merchant, "10.00")
    fm.publish(payment)
    partition, offset = fm.position(payment)

    with worker(fm, group, FAULT_POINT="ESCAPE_RUN", FAULT_PAYMENT_ID=payment) as w:
        assert w.wait_exit(60) == 1, w.diagnostics()

    lines = w.lines()
    last = lines[-1]
    assert (last["event"], last["level"], last["correlation_id"]) == ("worker_crashed", "critical", None), w.diagnostics()
    assert last["exception_class"] == "asyncio.exceptions.CancelledError"
    assert last["error"] == f"CancelledError: fault ESCAPE_RUN for payment {payment}"
    assert "in _escape_run\n" in last["stack_trace"], "the raising frame"
    assert w.stderr_path.read_text(encoding="utf-8") == ""

    assert w.wait_for("worker_started")["level"] == "warning", "an armed fault is announced (D-085)"
    assert len(w.events("fault_injected", point="ESCAPE_RUN", payment_id=str(payment))) == 1
    for name in ("processing_failed", "retry_scheduled", "processor_called", "worker_stopped"):
        assert w.events(name) == [], name
    # Nothing of the record was processed or committed: the next worker gets it again.
    assert status(fm, payment) == "AUTHORIZED"
    assert postings(fm, payment) == 0 and dedup_rows(fm, group, payment) == 0
    assert_not_past(committed(fm, group, partition), offset, "after the crash")
