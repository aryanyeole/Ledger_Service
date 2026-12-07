package dev.aryanyeole.ledgerapi.logging;

import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.pattern.ThrowableProxyConverter;
import ch.qos.logback.classic.spi.ILoggingEvent;

import org.slf4j.event.KeyValuePair;
import org.springframework.boot.json.JsonWriter;
import org.springframework.boot.logging.structured.StructuredLogFormatter;
import org.springframework.core.env.Environment;

import dev.aryanyeole.ledgerapi.api.CorrelationIdFilter;

// Every stdout line as one flat JSON object in the shared log contract (D-156,
// docs/observability/log-contract.md). Set by class name in logging.structured.format.console; Boot
// creates it and supplies the constructor's arguments.
//  - Every line: timestamp, level, service, version, correlation_id (MDC, or null), event (or null).
//  - Event lines (LogEvent.emit): the event's registered keys. Framework lines: message and logger.
//  - A line logged with a throwable: stack_trace, one string.
// Nothing else reaches a line: key-value pairs on framework lines and other MDC keys are dropped, and
// logging.structured.json.* has no effect, because this takes none of the arguments Boot derives from it.
public class LogContractFormatter implements StructuredLogFormatter<ILoggingEvent> {

	// D-097's format: UTC, exactly six fractional digits (S truncates, never rounds), Z.
	private static final DateTimeFormatter TIMESTAMP = DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH:mm:ss.SSSSSS'Z'")
		.withZone(ZoneOffset.UTC);

	private static final JsonWriter<Map<String, Object>> JSON = JsonWriter.standard();

	private final String service;

	private final String version;

	private final ThrowableProxyConverter stackTraces;

	public LogContractFormatter(Environment environment, ThrowableProxyConverter stackTraces) {
		this.service = environment.getRequiredProperty("spring.application.name");
		this.version = ServiceVersion.current().value();
		this.stackTraces = stackTraces;
	}

	@Override
	public String format(ILoggingEvent line) {
		List<KeyValuePair> pairs = (line.getKeyValuePairs() != null) ? line.getKeyValuePairs() : List.of();
		LogEvent event = eventOf(pairs);
		Map<String, Object> json = new LinkedHashMap<>();
		json.put("timestamp", timestamp(line.getInstant()));
		json.put("level", level(line.getLevel()));
		json.put("service", this.service);
		json.put("version", this.version);
		json.put("correlation_id", line.getMDCPropertyMap().get(CorrelationIdFilter.MDC_KEY));
		json.put(LogEvent.KEY, (event != null) ? event.eventName() : null);
		if (event != null) {
			pairs.stream().filter((pair) -> event.keys().contains(pair.key)).forEach((pair) -> json.put(pair.key, pair.value));
		}
		else {
			json.put("message", line.getFormattedMessage());
			json.put("logger", line.getLoggerName());
		}
		if (line.getThrowableProxy() != null) {
			json.put("stack_trace", this.stackTraces.convert(line));
		}
		return JSON.writeToString(json) + "\n";
	}

	static String timestamp(Instant instant) {
		return TIMESTAMP.format(instant);
	}

	// The worker's level names.
	static String level(Level level) {
		return switch (level.toInt()) {
			case Level.ERROR_INT -> "error";
			case Level.WARN_INT -> "warning";
			case Level.INFO_INT -> "info";
			default -> "debug";
		};
	}

	private static LogEvent eventOf(List<KeyValuePair> pairs) {
		for (KeyValuePair pair : pairs) {
			if (pair.value instanceof LogEvent event && LogEvent.KEY.equals(pair.key)) {
				return event;
			}
		}
		return null;
	}

}
