package dev.aryanyeole.ledgerapi.logging;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationEnvironmentPreparedEvent;
import org.springframework.boot.context.logging.LoggingApplicationListener;
import org.springframework.context.ApplicationListener;
import org.springframework.core.Ordered;

// One WARNING at startup when the process has no usable GIT_SHA (D-156). Runs right after Boot has set
// up logging, so it is the first line, even of a startup that then fails. Registered in
// META-INF/spring.factories.
public class VersionUnknownListener implements ApplicationListener<ApplicationEnvironmentPreparedEvent>, Ordered {

	private static final Logger log = LoggerFactory.getLogger(VersionUnknownListener.class);

	private final ServiceVersion version;

	public VersionUnknownListener() {
		this(ServiceVersion.current());
	}

	VersionUnknownListener(ServiceVersion version) {
		this.version = version;
	}

	@Override
	public void onApplicationEvent(ApplicationEnvironmentPreparedEvent event) {
		if (this.version.unknownReason() != null) {
			LogEvent.VERSION_UNKNOWN.emit(log, "reason", this.version.unknownReason());
		}
	}

	@Override
	public int getOrder() {
		return LoggingApplicationListener.DEFAULT_ORDER + 1;
	}

}
