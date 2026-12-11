package dev.aryanyeole.ledgerapi.api;

import java.io.IOException;
import java.util.UUID;
import java.util.regex.Pattern;

import jakarta.servlet.DispatcherType;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import org.springframework.web.context.request.RequestAttributes;
import org.springframework.web.context.request.WebRequest;
import org.springframework.web.filter.OncePerRequestFilter;
import org.springframework.web.servlet.HandlerMapping;
import org.springframework.web.servlet.resource.ResourceHttpRequestHandler;

import dev.aryanyeole.ledgerapi.logging.LogEvent;

// Every request carries a correlation id: the caller's X-Correlation-Id when it is a safe
// token, otherwise a fresh UUID. It is in the MDC for the whole request (so every log line
// can carry it) and echoed on the response, including error responses from later filters.
// Runs before ApiKeyFilter so 401s carry it too. Being outermost, it also logs request_completed, once
// per request, 401s included (D-156). It doesn't run on the management port, so scrapes log nothing.
@Component
@Order(CorrelationIdFilter.ORDER)
public class CorrelationIdFilter extends OncePerRequestFilter {

	public static final String HEADER = "X-Correlation-Id";

	public static final String MDC_KEY = "correlation_id";

	static final int ORDER = Ordered.HIGHEST_PRECEDENCE + 1;

	private static final Logger log = LoggerFactory.getLogger(CorrelationIdFilter.class);

	private static final String ATTRIBUTE = CorrelationIdFilter.class.getName() + ".id";

	// Caller-supplied ids end up in logs and headers: no whitespace, control characters or
	// separators, and a bounded length. Anything else is replaced, not rejected.
	private static final Pattern SAFE_ID = Pattern.compile("[A-Za-z0-9._-]{1,64}");

	@Override
	protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
			throws ServletException, IOException {
		String id = correlationId(request);
		request.setAttribute(ATTRIBUTE, id);
		response.setHeader(HEADER, id);
		MDC.put(MDC_KEY, id);
		long started = System.nanoTime();
		boolean returned = false;
		try {
			chain.doFilter(request, response);
			returned = true;
		}
		finally {
			try {
				// Not on the error dispatch: one line per request.
				if (request.getDispatcherType() == DispatcherType.REQUEST) {
					// An exception that escapes the chain becomes the container's 500 after this filter.
					int status = returned ? response.getStatus() : HttpServletResponse.SC_INTERNAL_SERVER_ERROR;
					LogEvent.REQUEST_COMPLETED.emit(log, "method", request.getMethod(), "route", route(request),
							"status", status, "duration_ms", (System.nanoTime() - started) / 1_000_000);
				}
			}
			finally {
				MDC.remove(MDC_KEY);
			}
		}
	}

	/** Whether this filter saw the request: true on the main port, false on the management port (D-160). */
	static boolean saw(WebRequest request) {
		return request.getAttribute(ATTRIBUTE, RequestAttributes.SCOPE_REQUEST) != null;
	}

	// The matched pattern, never the raw path. Null when no handler matched: a 401, a 405, or an unknown
	// path, which only Spring's static-resource catch-all (/**) picks up before it becomes a 404.
	private static String route(HttpServletRequest request) {
		Object pattern = request.getAttribute(HandlerMapping.BEST_MATCHING_PATTERN_ATTRIBUTE);
		Object handler = request.getAttribute(HandlerMapping.BEST_MATCHING_HANDLER_ATTRIBUTE);
		return (pattern == null || handler instanceof ResourceHttpRequestHandler) ? null : pattern.toString();
	}

	// The container's error dispatch runs after the original request has left this filter;
	// it reuses the same id so error-page logging stays correlated.
	@Override
	protected boolean shouldNotFilterErrorDispatch() {
		return false;
	}

	private static String correlationId(HttpServletRequest request) {
		if (request.getAttribute(ATTRIBUTE) instanceof String existing) {
			return existing;
		}
		String supplied = request.getHeader(HEADER);
		if (supplied != null && SAFE_ID.matcher(supplied).matches()) {
			return supplied;
		}
		return UUID.randomUUID().toString();
	}

}
