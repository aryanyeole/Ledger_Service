# Log contract

The shared log format of ledger-api and the settlement worker (D-156, D-157; worker events D-090). Every line a service writes to stdout is one flat JSON object. Key names are the worker's, and D-090 forbids renaming them. Adding keys is allowed.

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
| `stack_trace` | The line was logged with a throwable. One string |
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

`exception_class` is a Java class name. It isn't called `error_class` because in the worker's `retry_scheduled` and `reconciliation_failed` that key is the D-107 failure class (`Transient`, `Unclassified`, …).

## Worker events

Registered in `services/settlement-worker/src/settlement_worker/events.py`.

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

## Worker gaps, closed in T2

- No `version` key.
- `timestamp` has variable width: Python's `isoformat()` leaves the fraction out when microseconds are 0 (`2026-12-06T10:11:12Z`). Fixed in T2 (D-159).
