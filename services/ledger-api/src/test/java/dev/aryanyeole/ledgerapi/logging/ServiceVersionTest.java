package dev.aryanyeole.ledgerapi.logging;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

import java.util.List;
import java.util.Map;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.LoggerFactory;

// GIT_SHA's rule and the version_unknown warning (D-156), from a map: the process's own value is fixed
// per Surefire execution (LogContractTest, LogContractUnknownVersionTest).
class ServiceVersionTest {

	@ParameterizedTest
	@ValueSource(strings = { "0123abc", "0123456789abcdef0123456789abcdef01234567" })
	void lowercaseHexOf7To40IsTheVersion(String sha) {
		assertThat(resolve(sha)).isEqualTo(new ServiceVersion(sha, null));
		assertThat(warnings(resolve(sha))).isEmpty();
	}

	@Test
	void absentOrEmptyIsUnset() {
		assertThat(ServiceVersion.resolve(Map.of())).isEqualTo(new ServiceVersion("unknown", "unset"));
		assertThat(resolve("")).isEqualTo(new ServiceVersion("unknown", "unset"));
	}

	// Uppercase, 6 and 41 characters, non-hex, whitespace around a valid value.
	@ParameterizedTest
	@ValueSource(strings = { "0123ABC", "0123ab", "0123456789abcdef0123456789abcdef012345678", "v1.2.3-rc", " 0123abc",
			"0123abc\n" })
	void anythingElseIsInvalidAndNeverEchoed(String value) {
		assertThat(resolve(value)).isEqualTo(new ServiceVersion("unknown", "invalid"));
		assertThat(warnings(resolve(value))).singleElement().satisfies((warning) -> {
			assertThat(warning.getLevel()).isEqualTo(Level.WARN);
			assertThat(warning.getKeyValuePairs()).extracting((pair) -> pair.key, (pair) -> pair.value)
				.containsExactly(tuple("event", LogEvent.VERSION_UNKNOWN), tuple("reason", "invalid"));
			assertThat(warning.getFormattedMessage() + warning.getKeyValuePairs()).doesNotContain(value.strip());
		});
	}

	private static ServiceVersion resolve(String value) {
		return ServiceVersion.resolve(Map.of("GIT_SHA", value));
	}

	private static List<ILoggingEvent> warnings(ServiceVersion version) {
		Logger logger = (Logger) LoggerFactory.getLogger(VersionUnknownListener.class);
		ListAppender<ILoggingEvent> lines = new ListAppender<>();
		lines.start();
		logger.addAppender(lines);
		try {
			new VersionUnknownListener(version).onApplicationEvent(null);
		}
		finally {
			logger.detachAppender(lines);
		}
		return lines.list;
	}

}
