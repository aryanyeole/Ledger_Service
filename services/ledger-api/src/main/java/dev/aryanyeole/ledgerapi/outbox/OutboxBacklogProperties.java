package dev.aryanyeole.ledgerapi.outbox;

import java.time.Duration;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

// ledger.outbox.backlog.* (D-164). enabled creates the sampler, scheduled its scheduler; main config
// sets both true, src/test/resources/application.properties both false (D-096), and migrate-only
// mode forces both false (D-083). Bound and validated whether or not the sampler is enabled, so an
// invalid value fails startup on every instance. statement-timeout becomes the JDBC query timeout,
// which pgjdbc takes in whole seconds: anything else would be silently truncated (0 means none).
@ConfigurationProperties("ledger.outbox.backlog")
public record OutboxBacklogProperties(@DefaultValue("false") boolean enabled,
		@DefaultValue("false") boolean scheduled, @DefaultValue("5s") Duration interval,
		@DefaultValue("2s") Duration statementTimeout) {

	public OutboxBacklogProperties {
		if (interval == null || interval.isNegative() || interval.isZero()) {
			throw new IllegalArgumentException("ledger.outbox.backlog.interval must be positive, was " + interval);
		}
		if (statementTimeout == null || statementTimeout.getSeconds() < 1 || statementTimeout.getNano() != 0
				|| statementTimeout.getSeconds() > Integer.MAX_VALUE) {
			throw new IllegalArgumentException(
					"ledger.outbox.backlog.statement-timeout must be a whole number of seconds, at least 1s, was "
							+ statementTimeout);
		}
	}

	/** The JDBC query timeout, in seconds. */
	int statementTimeoutSeconds() {
		return (int) this.statementTimeout.getSeconds();
	}

}
