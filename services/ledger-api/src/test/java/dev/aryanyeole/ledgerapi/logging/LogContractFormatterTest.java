package dev.aryanyeole.ledgerapi.logging;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.util.List;
import java.util.Map;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.pattern.ThrowableProxyConverter;
import ch.qos.logback.classic.spi.LoggingEvent;
import ch.qos.logback.classic.spi.ThrowableProxy;

import org.junit.jupiter.api.Test;
import org.slf4j.event.KeyValuePair;
import org.springframework.mock.env.MockEnvironment;

import tools.jackson.databind.JsonNode;

import dev.aryanyeole.ledgerapi.LogLines;

// The formatter alone (D-156): no Spring logging setup, one hand-built event per case.
class LogContractFormatterTest {

	private final LogContractFormatter formatter = formatter();

	private static LogContractFormatter formatter() {
		ThrowableProxyConverter stackTraces = new ThrowableProxyConverter();
		stackTraces.start();
		return new LogContractFormatter(new MockEnvironment().withProperty("spring.application.name", "ledger-api"),
				stackTraces);
	}

	@Test
	void timestampHasExactlySixDigitsTruncated() {
		assertThat(LogContractFormatter.timestamp(Instant.parse("2026-12-06T10:11:12Z")))
			.isEqualTo("2026-12-06T10:11:12.000000Z");
		assertThat(LogContractFormatter.timestamp(Instant.parse("2026-12-06T10:11:12.120Z")))
			.isEqualTo("2026-12-06T10:11:12.120000Z");
		assertThat(LogContractFormatter.timestamp(Instant.parse("2026-12-06T10:11:12.999999999Z"))).as("never rounded")
			.isEqualTo("2026-12-06T10:11:12.999999Z");
	}

	@Test
	void levelsAreTheWorkersNames() {
		assertThat(List.of(Level.TRACE, Level.DEBUG, Level.INFO, Level.WARN, Level.ERROR))
			.extracting(LogContractFormatter::level)
			.containsExactly("debug", "debug", "info", "warning", "error");
	}

	@Test
	void frameworkLineHasOnlyMessageAndLogger() {
		LoggingEvent event = event(Level.INFO, "said \"hi\"\nand\\left", Map.of("other", "mdc"));
		event.setKeyValuePairs(List.of(new KeyValuePair("extra", "pair"), new KeyValuePair("event", "not_ours")));
		JsonNode line = format(event);
		assertThat(line.propertyNames()).containsExactly("timestamp", "level", "service", "version", "correlation_id",
				"event", "message", "logger");
		assertThat(line.get("correlation_id").isNull()).as("correlation_id is JSON null").isTrue();
		assertThat(line.get("event").isNull()).as("event is JSON null").isTrue();
		assertThat(LogLines.text(line, "timestamp")).isEqualTo("2026-12-06T10:11:12.123456Z");
		assertThat(LogLines.text(line, "message")).isEqualTo("said \"hi\"\nand\\left");
		assertThat(LogLines.text(line, "logger")).isEqualTo("test.logger");
	}

	@Test
	void eventLineHasItsKeysWithJsonTypesAndNoMessage() {
		LoggingEvent event = event(Level.INFO, "request_completed", Map.of("correlation_id", "c-1"));
		event.setKeyValuePairs(List.of(new KeyValuePair("event", LogEvent.REQUEST_COMPLETED),
				new KeyValuePair("method", "GET"), new KeyValuePair("route", null), new KeyValuePair("status", 401),
				new KeyValuePair("duration_ms", 7L)));
		JsonNode line = format(event);
		assertThat(line.propertyNames()).containsExactly("timestamp", "level", "service", "version", "correlation_id",
				"event", "method", "route", "status", "duration_ms");
		assertThat(LogLines.text(line, "correlation_id")).isEqualTo("c-1");
		assertThat(LogLines.text(line, "event")).isEqualTo("request_completed");
		assertThat(line.get("route").isNull()).as("route is JSON null").isTrue();
		assertThat(line.get("status").isIntegralNumber()).isTrue();
		assertThat(line.get("duration_ms").isIntegralNumber()).isTrue();
	}

	@Test
	void throwableBecomesOneStackTraceString() {
		LoggingEvent event = event(Level.ERROR, "boom", Map.of());
		event.setThrowableProxy(
				new ThrowableProxy(new IllegalStateException("outer", new IllegalArgumentException("inner"))));
		assertThat(LogLines.text(format(event), "stack_trace")).contains("IllegalStateException: outer", "\tat ",
				"Caused by: java.lang.IllegalArgumentException: inner");
	}

	private static LoggingEvent event(Level level, String message, Map<String, String> mdc) {
		LoggingEvent event = new LoggingEvent();
		event.setLoggerContext(new LoggerContext());
		event.setLoggerName("test.logger");
		event.setLevel(level);
		event.setMessage(message);
		event.setInstant(Instant.parse("2026-12-06T10:11:12.123456789Z"));
		event.setMDCPropertyMap(mdc);
		return event;
	}

	private JsonNode format(LoggingEvent event) {
		String line = this.formatter.format(event);
		assertThat(line).endsWith("\n");
		List<JsonNode> lines = LogLines.parse(line);
		assertThat(lines).as("one line").hasSize(1);
		return lines.get(0);
	}

}
