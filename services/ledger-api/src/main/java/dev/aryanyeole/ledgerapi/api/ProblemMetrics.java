package dev.aryanyeole.ledgerapi.api;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;

import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

// ledger.api.problems{code, status}: one per problem response on the main port (D-161). ProblemHandler
// counts what it renders; IdempotencyService counts stored outcomes, which never reach the handler.
public final class ProblemMetrics {

	public static final String PROBLEMS = "ledger.api.problems";

	static final String UNKNOWN = "unknown";

	private final MeterRegistry registry;

	public ProblemMetrics(MeterRegistry registry) {
		this.registry = registry;
	}

	void count(String code, int status) {
		Counter.builder(PROBLEMS)
			.description("Problem responses by code and HTTP status")
			.tag("code", code)
			.tag("status", Integer.toString(status))
			.register(this.registry)
			.increment();
	}

	/** A stored problem body, from the database or Redis. A code outside ProblemCode is "unknown". */
	public void countStored(int status, String body) {
		count(storedCode(body), status);
	}

	private static String storedCode(String body) {
		try {
			String code = JsonMapper.shared().readTree(body).path(ProblemHandler.CODE).asString("");
			for (ProblemCode known : ProblemCode.values()) {
				if (known.value().equals(code)) {
					return code;
				}
			}
		}
		catch (JacksonException ex) {
			// Not JSON: unknown. Counting never changes the response.
		}
		return UNKNOWN;
	}

}
