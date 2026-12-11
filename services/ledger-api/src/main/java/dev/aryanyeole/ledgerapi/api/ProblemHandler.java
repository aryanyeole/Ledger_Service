package dev.aryanyeole.ledgerapi.api;

import java.util.Locale;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.context.request.WebRequest;
import org.springframework.web.servlet.mvc.method.annotation.ResponseEntityExceptionHandler;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;

import tools.jackson.core.exc.InputCoercionException;
import tools.jackson.databind.DatabindException;

import dev.aryanyeole.ledgerapi.db.DbErrors;
import dev.aryanyeole.ledgerapi.logging.LogEvent;
import dev.aryanyeole.ledgerapi.money.StoredAmountUnrepresentableException;

// The one error handler: every error response is RFC 9457 application/problem+json with a
// machine-readable `code`. Framework exceptions keep Spring's status and generic detail and
// get a code derived from the status. Anything unexpected is a 500 whose body says nothing
// about the cause; the exception itself goes only to the server log, as one ERROR event (D-157): a
// sub-cent stored amount names the account and has no stack trace, a deadlock and anything else do.
// Each response is counted once (D-161), except on the management port, whose unknown paths this class
// renders too (the management context inherits it).
@RestControllerAdvice
public class ProblemHandler extends ResponseEntityExceptionHandler {

	public static final String CODE = "code";

	private static final Logger log = LoggerFactory.getLogger(ProblemHandler.class);

	private final ProblemMetrics metrics;

	private final Counter deadlocks;

	ProblemHandler(MeterRegistry meterRegistry) {
		this.metrics = new ProblemMetrics(meterRegistry);
		this.deadlocks = Counter.builder("ledger.db.deadlocks")
			.description("Requests that failed with 40P01, deadlock_detected")
			.register(meterRegistry);
	}

	@ExceptionHandler(ApiException.class)
	ResponseEntity<ProblemDetail> handleApiException(ApiException ex, WebRequest request) {
		count(ex.code().value(), ex.status(), request);
		return ResponseEntity.status(ex.status()).headers(ex.headers()).body(problemDetail(ex));
	}

	@ExceptionHandler(Exception.class)
	ResponseEntity<ProblemDetail> handleUnexpected(Exception ex, WebRequest request) {
		if (ex instanceof StoredAmountUnrepresentableException stored) {
			LogEvent.STORED_AMOUNT_UNREPRESENTABLE.emit(log, "account_id", stored.accountId(), "source",
					stored.source().toString());
		}
		else if (DbErrors.DEADLOCK_DETECTED.equals(DbErrors.sqlState(ex))) {
			this.deadlocks.increment();
			LogEvent.DEADLOCK_DETECTED.emit(log, ex, "sqlstate", DbErrors.DEADLOCK_DETECTED);
		}
		else {
			LogEvent.UNHANDLED_EXCEPTION.emit(log, ex, "exception_class", ex.getClass().getName());
		}
		ProblemDetail body = ProblemDetail.forStatusAndDetail(HttpStatus.INTERNAL_SERVER_ERROR,
				"An unexpected error occurred.");
		body.setProperty(CODE, ProblemCode.INTERNAL_ERROR.value());
		count(ProblemCode.INTERNAL_ERROR.value(), HttpStatus.INTERNAL_SERVER_ERROR, request);
		return ResponseEntity.internalServerError().body(body);
	}

	// A deserializer that rejects a value (e.g. an invalid amount) surfaces here, wrapped by
	// Jackson and the message converter; its own code and detail win. Otherwise: readable
	// JSON that doesn't fit the request (unknown field, wrong scalar type, out-of-range
	// integer; D-046, D-065) is invalid_request; unreadable JSON is malformed_request.
	@Override
	protected ResponseEntity<Object> handleHttpMessageNotReadable(HttpMessageNotReadableException ex,
			HttpHeaders headers, HttpStatusCode status, WebRequest request) {
		boolean doesNotFit = false;
		for (Throwable cause = ex.getCause(); cause != null; cause = cause.getCause()) {
			if (cause instanceof ApiException apiException) {
				count(apiException.code().value(), apiException.status(), request);
				return ResponseEntity.status(apiException.status()).body(problemDetail(apiException));
			}
			if (cause instanceof DatabindException || cause instanceof InputCoercionException) {
				doesNotFit = true;
			}
		}
		ProblemDetail body = doesNotFit
				? ProblemDetail.forStatusAndDetail(status, "Request body does not match the expected fields and types.")
				: ProblemDetail.forStatusAndDetail(status, "Request body is not readable JSON.");
		body.setProperty(CODE,
				(doesNotFit ? ProblemCode.INVALID_REQUEST : ProblemCode.MALFORMED_REQUEST).value());
		return handleExceptionInternal(ex, body, headers, status, request);
	}

	@Override
	protected ResponseEntity<Object> handleExceptionInternal(Exception ex, Object body, HttpHeaders headers,
			HttpStatusCode statusCode, WebRequest request) {
		ProblemDetail problem = (body instanceof ProblemDetail pd) ? pd : ProblemDetail.forStatus(statusCode);
		if (problem.getProperties() == null || !problem.getProperties().containsKey(CODE)) {
			problem.setProperty(CODE, codeFor(statusCode));
		}
		ResponseEntity<Object> response = super.handleExceptionInternal(ex, problem, headers, statusCode, request);
		// Null when the response was already committed: no problem response is sent.
		if (response != null) {
			count(String.valueOf(problem.getProperties().get(CODE)), statusCode, request);
		}
		return response;
	}

	private void count(String code, HttpStatusCode status, WebRequest request) {
		if (CorrelationIdFilter.saw(request)) {
			this.metrics.count(code, status.value());
		}
	}

	/** The body for an ApiException; stored outcomes are rendered from this too (D-044). */
	public static ProblemDetail problemDetail(ApiException ex) {
		ProblemDetail body = ProblemDetail.forStatusAndDetail(ex.status(), ex.getMessage());
		body.setProperty(CODE, ex.code().value());
		return body;
	}

	// NOT_FOUND -> not_found, METHOD_NOT_ALLOWED -> method_not_allowed, ...
	private static String codeFor(HttpStatusCode statusCode) {
		HttpStatus status = HttpStatus.resolve(statusCode.value());
		if (status == null || status.is5xxServerError()) {
			return ProblemCode.INTERNAL_ERROR.value();
		}
		return status.name().toLowerCase(Locale.ROOT);
	}

}
