package dev.aryanyeole.ledgerapi.logging;

import java.util.Set;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.turbo.TurboFilter;
import ch.qos.logback.core.spi.FilterReply;

import org.slf4j.Marker;

// Drops everything below INFO from the two Tomcat loggers that write request data, whatever their level
// is (BUG-019, D-176, Tomcat 11.0.24). LedgerApiApplication.hardenTomcatLogging doesn't cover them:
// neither line goes through UserDataHelper.
//  - Http11Processor: for an invalid request, AbstractProcessor.setErrorState logs the parse exception at
//    DEBUG, and the exception quotes the header line.
//  - Http11InputBuffer: logs every request's raw bytes at TRACE, valid requests included.
// No other logger is affected.
class TomcatRequestDataLogFilter extends TurboFilter {

	static final Set<String> LOGGERS = Set.of("org.apache.coyote.http11.Http11Processor",
			"org.apache.coyote.http11.Http11InputBuffer");

	@Override
	public FilterReply decide(Marker marker, Logger logger, Level level, String format, Object[] params, Throwable t) {
		return (!level.isGreaterOrEqual(Level.INFO) && LOGGERS.contains(logger.getName())) ? FilterReply.DENY
				: FilterReply.NEUTRAL;
	}

}
