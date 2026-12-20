package dev.aryanyeole.ledgerapi.outbox;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Configuration;

// ledger.outbox.backlog.* binding and validation (D-164). Only the properties are bound here, in a
// context with nothing else in it. An invalid value fails the context, and the root cause names the
// property. statement-timeout is a JDBC query timeout, whole seconds only: 1500ms would otherwise be
// truncated to 1 s, and anything under 1 s to 0, which means no timeout at all.
class OutboxBacklogPropertiesTest {

	private final ApplicationContextRunner runner = new ApplicationContextRunner()
		.withUserConfiguration(PropertiesOnly.class);

	@Test
	void defaults() {
		this.runner.run((context) -> {
			assertThat(context).hasNotFailed();
			OutboxBacklogProperties properties = context.getBean(OutboxBacklogProperties.class);
			assertThat(properties.enabled()).isFalse();
			assertThat(properties.scheduled()).isFalse();
			assertThat(properties.interval()).isEqualTo(Duration.ofSeconds(5));
			assertThat(properties.statementTimeout()).isEqualTo(Duration.ofSeconds(2));
			assertThat(properties.statementTimeoutSeconds()).isEqualTo(2);
		});
	}

	@ParameterizedTest(name = "statement-timeout={0}")
	@CsvSource({ "1s, 1", "3000ms, 3", "1m, 60" })
	void wholeSecondStatementTimeoutsBind(String value, int seconds) {
		this.runner.withPropertyValues("ledger.outbox.backlog.statement-timeout=" + value)
			.run((context) -> assertThat(context.getBean(OutboxBacklogProperties.class).statementTimeoutSeconds())
				.isEqualTo(seconds));
	}

	@ParameterizedTest(name = "{0}={1}")
	@CsvSource({ "interval, 0s", "interval, -1s", "statement-timeout, 0s", "statement-timeout, -1s",
			"statement-timeout, 500ms", "statement-timeout, 1500ms" })
	void invalidValuesFailStartup(String property, String value) {
		String name = "ledger.outbox.backlog." + property;
		this.runner.withPropertyValues(name + "=" + value).run((context) -> {
			assertThat(context).hasFailed();
			assertThat(context.getStartupFailure()).rootCause()
				.isInstanceOf(IllegalArgumentException.class)
				.hasMessageContaining(name);
		});
	}

	@Configuration(proxyBeanMethods = false)
	@EnableConfigurationProperties(OutboxBacklogProperties.class)
	static class PropertiesOnly {

	}

}
