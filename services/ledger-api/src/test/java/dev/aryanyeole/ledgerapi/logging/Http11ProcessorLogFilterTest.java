package dev.aryanyeole.ledgerapi.logging;

import static org.assertj.core.api.Assertions.assertThat;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.turbo.TurboFilter;
import ch.qos.logback.core.spi.FilterReply;

import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.slf4j.Marker;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.logging.LogLevel;
import org.springframework.boot.logging.LoggingSystem;
import org.springframework.context.ConfigurableApplicationContext;

// Http11ProcessorLogFilter stays installed (D-176) through a runtime level change and through Boot setting
// up Logback again in the same JVM. What it keeps out of the log is Bug019HeaderLoggingTest's.
class Http11ProcessorLogFilterTest {

	private static final String SIBLING = "org.apache.coyote.http11.Http11InputBuffer";

	private final LoggerContext logback = (LoggerContext) LoggerFactory.getILoggerFactory();

	static class Empty {

	}

	static class Decoy extends TurboFilter {

		@Override
		public FilterReply decide(Marker marker, Logger logger, Level level, String format, Object[] params,
				Throwable t) {
			return FilterReply.NEUTRAL;
		}

	}

	@Test
	void survivesALevelChangeAndAffectsNoOtherLogger() {
		try (ConfigurableApplicationContext context = start()) {
			LoggingSystem logging = context.getBean(LoggingSystem.class);
			logging.setLogLevel(Http11ProcessorLogFilter.LOGGER, LogLevel.TRACE);
			logging.setLogLevel(SIBLING, LogLevel.TRACE);
			try {
				assertThat(installed()).as("filters installed after setLogLevel").isEqualTo(1);
				Logger filtered = this.logback.getLogger(Http11ProcessorLogFilter.LOGGER);
				assertThat(filtered.getLevel()).as("the configured level").isEqualTo(Level.TRACE);
				assertThat(filtered.isTraceEnabled()).isFalse();
				assertThat(filtered.isDebugEnabled()).isFalse();
				assertThat(filtered.isInfoEnabled()).isTrue();
				assertThat(this.logback.getLogger(SIBLING).isTraceEnabled()).as("another Tomcat logger").isTrue();
			}
			finally {
				logging.setLogLevel(Http11ProcessorLogFilter.LOGGER, null);
				logging.setLogLevel(SIBLING, null);
			}
		}
	}

	// Closing a context lets the next one set up Logback again. The decoy proves that really happened.
	@Test
	void survivesLoggingBeingSetUpAgain() {
		start().close();
		this.logback.addTurboFilter(new Decoy());
		try (ConfigurableApplicationContext context = start()) {
			assertThat(this.logback.getTurboFilterList()).as("the reset removed the decoy")
				.noneMatch(Decoy.class::isInstance);
			assertThat(installed()).as("filters installed after the reset").isEqualTo(1);
		}
		assertThat(installed()).as("filters installed after the context closed").isEqualTo(1);
	}

	private long installed() {
		return this.logback.getTurboFilterList().stream().filter(Http11ProcessorLogFilter.class::isInstance).count();
	}

	private static ConfigurableApplicationContext start() {
		return new SpringApplicationBuilder(Empty.class).web(WebApplicationType.NONE).run();
	}

}
