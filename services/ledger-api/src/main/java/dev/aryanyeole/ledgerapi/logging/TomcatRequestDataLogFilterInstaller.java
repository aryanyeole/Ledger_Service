package dev.aryanyeole.ledgerapi.logging;

import ch.qos.logback.classic.LoggerContext;

import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationEnvironmentPreparedEvent;
import org.springframework.boot.context.logging.LoggingApplicationListener;
import org.springframework.context.ApplicationListener;
import org.springframework.core.Ordered;

// Installs TomcatRequestDataLogFilter right after Boot has set up logging (D-176). Boot's setup resets
// Logback, which removes every turbo filter, and it can run again in one JVM (a later context, once an
// earlier one has closed), so this runs at every application start. Level changes don't touch turbo
// filters. Registered in META-INF/spring.factories.
public class TomcatRequestDataLogFilterInstaller
		implements ApplicationListener<ApplicationEnvironmentPreparedEvent>, Ordered {

	@Override
	public void onApplicationEvent(ApplicationEnvironmentPreparedEvent event) {
		LoggerContext logback = (LoggerContext) LoggerFactory.getILoggerFactory();
		if (logback.getTurboFilterList().stream().noneMatch(TomcatRequestDataLogFilter.class::isInstance)) {
			TomcatRequestDataLogFilter filter = new TomcatRequestDataLogFilter();
			filter.setContext(logback);
			filter.start();
			logback.addTurboFilter(filter);
		}
	}

	@Override
	public int getOrder() {
		return LoggingApplicationListener.DEFAULT_ORDER + 1;
	}

}
