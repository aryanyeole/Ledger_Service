package dev.aryanyeole.ledgerapi.logging;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

// The event registry (D-156, D-157), written out here independently, like the worker's test_log_events.
class LogEventTest {

	private static final Logger log = LoggerFactory.getLogger(LogEventTest.class);

	@Test
	void namesAndKeysAreTheContract() {
		assertThat(Arrays.stream(LogEvent.values())
			.collect(Collectors.toMap(LogEvent::eventName, (event) -> Set.copyOf(event.keys())))).isEqualTo(
					Map.of("request_completed", Set.of("method", "route", "status", "duration_ms"),
							"outbox_published", Set.of("event_id", "event_type", "topic", "partition", "offset"),
							"stored_amount_unrepresentable", Set.of("account_id", "source"),
							"deadlock_detected", Set.of("sqlstate"),
							"unhandled_exception", Set.of("exception_class"),
							"version_unknown", Set.of("reason"),
							"outbox_backlog_sample_failed", Set.of("exception_class"),
							"outbox_backlog_sample_recovered", Set.of("failed_samples")));
	}

	@Test
	void noEventFieldReplacesAContractKey() {
		List<String> contract = List.of("timestamp", "level", "service", "version", "correlation_id", "event", "message",
				"logger", "stack_trace");
		for (LogEvent event : LogEvent.values()) {
			assertThat(event.keys()).as(event.eventName()).doesNotContainAnyElementsOf(contract).doesNotHaveDuplicates();
		}
	}

	@Test
	void emitRefusesAnyOtherKeySet() {
		assertThatIllegalArgumentException().isThrownBy(() -> LogEvent.DEADLOCK_DETECTED.emit(log));
		assertThatIllegalArgumentException().isThrownBy(() -> LogEvent.DEADLOCK_DETECTED.emit(log, "state", "40P01"));
		assertThatIllegalArgumentException().isThrownBy(() -> LogEvent.DEADLOCK_DETECTED.emit(log, "sqlstate"));
		assertThatIllegalArgumentException()
			.isThrownBy(() -> LogEvent.DEADLOCK_DETECTED.emit(log, "sqlstate", "40P01", "extra", 1));
	}

}
