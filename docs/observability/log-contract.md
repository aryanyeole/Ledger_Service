# Log contract

The shared log format of ledger-api and the settlement worker (D-156, D-157, D-159, D-178; worker events D-090). Every line a service writes to stdout is one flat JSON object. Key names are the worker's, and D-090 forbids renaming them (D-177 is the one exception). Adding keys is allowed.

## Every line

| Key | Value |
|---|---|
| `timestamp` | UTC, exactly six fractional digits, `Z`: `2026-12-06T10:11:12.000000Z`. D-097's format; extra digits are truncated, never rounded |
| `level` | `debug`, `info`, `warning`, `error` or `critical`. Java maps TRACE and DEBUG to `debug` and WARN to `warning`, and never emits `critical` |
| `service` | `ledger-api` (from `spring.application.name`) or `settlement-worker` |
| `version` | The process's environment variable `GIT_SHA`: 7–40 lowercase hex characters, otherwise `"unknown"` |
| `correlation_id` | The request's or message's id; JSON `null` when there is none |
| `event` | A stable snake_case name for a deliberate event; JSON `null` for a framework line |

## Some lines

| Key | When |
|---|---|
| `message`, `logger` | Framework lines only (`event` is null). In ledger-api this includes its own older free-text log statements |
| `stack_trace` | The line was logged with an exception; among the worker's events, only `worker_crashed`. One string |
| Event fields | Event lines only: exactly the keys registered for that event, at the top level |

ledger-api drops key-value pairs on framework lines and every MDC key except `correlation_id`. `logging.structured.json.*` has no effect.

## ledger-api events

Registered in `LogEvent`; `emit()` refuses any other key set.

| Event | Level | Fields | Written |
|---|---|---|---|
| `request_completed` | info | `method`, `route`, `status`, `duration_ms` | Once per HTTP request, 401s included. `route` is the matched pattern (`/v1/accounts/{id}/balance`), or null when no handler matched (401, unknown path, wrong method) |
| `outbox_published` | info | `event_id`, `event_type`, `topic`, `partition`, `offset` | Once per acked Kafka record, before the rows are marked published. A batch that rolls back after its acks is sent again, so the same `event_id` appears twice with different offsets |
| `stored_amount_unrepresentable` | error | `account_id`, `source` | A stored balance or entry amount has non-zero digits past 2 dp (D-056's 500). `source` is `db` or `cache`. No stack trace |
| `deadlock_detected` | error | `sqlstate` | A request failed with 40P01: the lock order is broken. With stack trace |
| `unhandled_exception` | error | `exception_class` | Any other exception behind a 500 from the catch-all handler. With stack trace |
| `version_unknown` | warning | `reason` | Once at startup when `GIT_SHA` is `unset` or `invalid`. Never shows the value |
| `outbox_backlog_sample_failed` | warning | `exception_class` | The first failed outbox backlog sample of a failure streak (D-164); later failures in the same streak write nothing. With stack trace |
| `outbox_backlog_sample_recovered` | info | `failed_samples` | The first successful backlog sample after a failure streak; `failed_samples` is how many samples the streak failed |


## Worker events

Registered in `services/settlement-worker/src/settlement_worker/events.py`; `emit()` refuses any other key set. Added or changed for this contract:

| Event | Level | Fields | Written |
|---|---|---|---|
| `processor_called`, `payment_settled`, `payment_released`, `duplicate_skipped`, `payment_not_authorized` | info | their own, plus `topic`, `partition`, `offset` | The coordinates are the consumed record's. The same three values on an `outbox_published` line name the relay's send of that copy |
| `drift_detected` | error | its own, plus `run_id` | `run_id` is the same on the run's `reconciliation_completed`. It counts per process |
| `reconciliation_completed` | info | its own, plus `oldest_authorized_created_at` | The oldest AUTHORIZED payment's `created_at` in the run's snapshot, in the D-097 format; null when no payment is AUTHORIZED (D-165) |
| `reconciliation_lock_unavailable` | warning | `run_id`, `exception_class` | `exception_class` is null when the 1 s bypass skipped the attempt: no Redis call was made, so there is no exception |
| `worker_crashed` | critical | `exception_class`, `error`, `stack_trace` | The last event before exit 1 (a library can still log after it), when an exception other than `SystemExit` gets out of the worker (Ctrl+C included). `error` is one line, at most 1 KiB. The traceback is only in `stack_trace`, not on stderr |
| `version_unknown` | warning | `reason` | Once, just before `worker_started`, when `GIT_SHA` is `unset` or `invalid`. A refused start doesn't write it: its only line is `config_invalid`, with version `"unknown"` |

### Worker framework lines

What Python and the libraries would print to stderr (D-178). `correlation_id` is null.

| `logger` | Level | What |
|---|---|---|
| The library's own (`aiokafka`, `asyncio`, …) | its own, from warning up | Stdlib logging. If the call's arguments don't fit its format, `message` is the raw format and `stack_trace` the formatting error |
| `py.warnings` | warning | Python warnings |
| `threading` | error | An exception that ended a thread |
| The object Python reports (`module.Class.__del__`) | warning | An exception Python can't raise |
| `settlement_worker.metrics` | warning | A failed `/metrics` request. A client that disconnects is logged at debug, so it isn't shown |

Not covered: output written straight to stderr by C extensions, by a fatal interpreter error, or before logging is configured.

## `error_class` and `exception_class`

- `exception_class` is an exception's fully qualified class name in either service: `java.lang.IllegalStateException`, `builtins.OSError`, `redis.exceptions.ConnectionError`.
- `error_class` is a failure classification, in the worker only (D-177):
  - the D-107 class (`Transient`, `Unclassified`, …) in `retry_scheduled` and `reconciliation_failed`;
  - the D-111 dead-letter class (`InvalidEvent`, `UnknownPayment`, `EventMismatch` or `Unclassified`) in `message_dead_lettered`, equal to the `dlq.error_class` header and the `settlement_dead_letters_total` label.

## Never logged, at any level

- `X-Api-Key` values (D-049, D-176)

## Not logged at INFO and above

INFO and above are the shipped levels.

- `Idempotency-Key` values (D-147)
- Request and response bodies
- Raw paths and query strings

`org.springframework.web` at DEBUG or TRACE does print request data, so those levels are for local diagnosis only:

| Logger | Level | Prints |
|---|---|---|
| `RequestResponseBodyMethodProcessor` | DEBUG, TRACE | The request body |
| `HttpEntityMethodProcessor` | DEBUG, TRACE | The response body |
| `HandlerMethod` | TRACE | The handler's arguments: the request body and the `Idempotency-Key` |
