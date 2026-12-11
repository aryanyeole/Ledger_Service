package dev.aryanyeole.ledgerapi.api;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

// The code label of a stored problem stays inside ProblemCode, whatever the stored text says (D-161).
class ProblemMetricsTest {

	@ParameterizedTest
	@CsvSource(delimiter = '|', quoteCharacter = '`', textBlock = """
			{"code": "insufficient_funds", "status": 422} | insufficient_funds
			{"code": "made_up", "status": 422}            | unknown
			{"code": {"nested": true}}                    | unknown
			{"status": 422}                               | unknown
			null                                          | unknown
			not json                                      | unknown
			``                                            | unknown
			""")
	void storedCodeIsAKnownCodeOrUnknown(String body, String code) {
		SimpleMeterRegistry registry = new SimpleMeterRegistry();
		new ProblemMetrics(registry).countStored(422, body);
		assertThat(registry.getMeters()).hasSize(1);
		assertThat(registry.get(ProblemMetrics.PROBLEMS).tags("code", code, "status", "422").counter().count())
			.isEqualTo(1);
	}

}
