package dev.aryanyeole.ledgerapi.logging;

import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;

import org.slf4j.Logger;
import org.slf4j.event.Level;
import org.slf4j.spi.LoggingEventBuilder;

// ledger-api's deliberate log events (D-156, docs/observability/log-contract.md): each one's level and
// exact keys, the Java counterpart of the worker's events.py. emit() refuses any other key set.
// correlation_id isn't a field here: LogContractFormatter takes it from the MDC on every line.
// Never a field: API keys, idempotency keys, request or response bodies, raw paths, query strings.
public enum LogEvent {

	REQUEST_COMPLETED(Level.INFO, "method", "route", "status", "duration_ms"),

	OUTBOX_PUBLISHED(Level.INFO, "event_id", "event_type", "topic", "partition", "offset"),

	/** source: db or cache, where the amount was read from (D-157). */
	STORED_AMOUNT_UNREPRESENTABLE(Level.ERROR, "account_id", "source"),

	DEADLOCK_DETECTED(Level.ERROR, "sqlstate"),

	// exception_class, not error_class: in the worker's retry events error_class is the D-107 class.
	UNHANDLED_EXCEPTION(Level.ERROR, "exception_class"),

	/** reason: unset or invalid; never the value. */
	VERSION_UNKNOWN(Level.WARN, "reason"),

	/** Once per failure streak of the outbox backlog sampler (D-164), with the stack trace. */
	OUTBOX_BACKLOG_SAMPLE_FAILED(Level.WARN, "exception_class"),

	/** failed_samples: how many samples the streak that just ended failed (D-164). */
	OUTBOX_BACKLOG_SAMPLE_RECOVERED(Level.INFO, "failed_samples");

	/** The key-value pair that marks a line as an event line; its value is the LogEvent itself. */
	static final String KEY = "event";

	private final Level level;

	private final List<String> keys;

	LogEvent(Level level, String... keys) {
		this.level = level;
		this.keys = List.of(keys);
	}

	/** The name on the line, e.g. request_completed. */
	public String eventName() {
		return name().toLowerCase(Locale.ROOT);
	}

	List<String> keys() {
		return this.keys;
	}

	public void emit(Logger log, Object... keysAndValues) {
		emit(log, null, keysAndValues);
	}

	/** Logs this event, with a stack_trace if thrown isn't null; the keys must be exactly the registered ones. */
	public void emit(Logger log, Throwable thrown, Object... keysAndValues) {
		LoggingEventBuilder line = log.atLevel(this.level).addKeyValue(KEY, this);
		Set<Object> given = new HashSet<>();
		for (int i = 0; i + 1 < keysAndValues.length; i += 2) {
			given.add(keysAndValues[i]);
			line = line.addKeyValue(String.valueOf(keysAndValues[i]), keysAndValues[i + 1]);
		}
		if (keysAndValues.length != 2 * this.keys.size() || !given.equals(Set.copyOf(this.keys))) {
			throw new IllegalArgumentException(eventName() + " needs exactly the keys " + this.keys);
		}
		if (thrown != null) {
			line = line.setCause(thrown);
		}
		line.log(eventName());
	}

}
