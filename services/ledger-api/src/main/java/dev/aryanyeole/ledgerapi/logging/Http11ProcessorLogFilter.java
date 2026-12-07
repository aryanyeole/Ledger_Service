package dev.aryanyeole.ledgerapi.logging;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.turbo.TurboFilter;
import ch.qos.logback.core.spi.FilterReply;

import org.slf4j.Marker;

// Drops everything below INFO from Tomcat's Http11Processor, whatever that logger's level is (BUG-019,
// D-176). For an invalid request, AbstractProcessor.setErrorState logs the parse exception there at
// DEBUG, and the exception quotes the header line, so a malformed X-Api-Key puts the key in the log.
// Unlike Tomcat's other line about invalid requests, it doesn't go through UserDataHelper, so
// LedgerApiApplication.hardenTomcatLogging doesn't cover it. No other logger is affected.
class Http11ProcessorLogFilter extends TurboFilter {

	static final String LOGGER = "org.apache.coyote.http11.Http11Processor";

	@Override
	public FilterReply decide(Marker marker, Logger logger, Level level, String format, Object[] params, Throwable t) {
		return (!level.isGreaterOrEqual(Level.INFO) && LOGGER.equals(logger.getName())) ? FilterReply.DENY
				: FilterReply.NEUTRAL;
	}

}
