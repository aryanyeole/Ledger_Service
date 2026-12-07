package dev.aryanyeole.ledgerapi;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.List;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;

import com.jayway.jsonpath.JsonPath;

import tools.jackson.databind.JsonNode;

import dev.aryanyeole.ledgerapi.api.ApiKeyFilter;
import dev.aryanyeole.ledgerapi.api.CorrelationIdFilter;
import dev.aryanyeole.ledgerapi.api.EdgeProbe;

// The shared log contract on a real server and real HTTP (D-156, docs/observability/log-contract.md).
// Its own context (marker property), so the capture includes that context's startup. @ExtendWith stays
// after @SpringBootTest: the test framework's own lines, plain text when this is the first class in the
// JVM, are then written before the capture starts.
@Import(TestcontainersConfiguration.class)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
		properties = { EdgeProbe.API_KEYS_PROPERTY, "ledger.test.context=log-contract" })
@ExtendWith(OutputCaptureExtension.class)
class LogContractTest {

	// The value pom.xml's default-test execution sets.
	private static final String GIT_SHA = "0123456789abcdef0123456789abcdef01234567";

	private static final HttpClient HTTP = HttpClient.newHttpClient();

	@LocalServerPort
	int port;

	@Test
	void everyStdoutLineIsAContractLineAndCarriesNoSecret(CapturedOutput output) throws Exception {
		String correlation = "lc-" + UUID.randomUUID();
		String idempotencyKey = "lc-key-" + UUID.randomUUID();
		String bodyMarker = "lc-body-" + UUID.randomUUID();
		String urlMarker = "lc-url-" + UUID.randomUUID();

		HttpResponse<String> created = send(correlation + "-create", EdgeProbe.API_KEY, request("/v1/accounts")
			.POST(json("{\"name\": \"" + bodyMarker + "\", \"type\": \"CUSTOMER\"}")));
		assertThat(created.statusCode()).isEqualTo(201);
		long account = ((Number) JsonPath.read(created.body(), "$.account_id")).longValue();
		assertThat(send(correlation + "-deposit", EdgeProbe.API_KEY,
				request("/v1/deposits").header("Idempotency-Key", idempotencyKey)
					.POST(json("{\"account_id\": " + account + ", \"amount\": \"73519.42\"}")))
			.statusCode()).isEqualTo(201);
		assertThat(send(correlation + "-balance", EdgeProbe.API_KEY,
				request("/v1/accounts/" + account + "/balance?q=" + urlMarker))
			.body()).contains("73519.42");
		assertThat(send(correlation + "-401", EdgeProbe.API_KEY + "-wrong", request("/v1/transactions")).statusCode())
			.isEqualTo(401);
		assertThat(send(correlation + "-404", EdgeProbe.API_KEY, request("/v1/" + urlMarker)).statusCode())
			.isEqualTo(404);

		List<JsonNode> completed = LogLines.await(() -> LogLines.containing(output.getOut(), correlation)
			.stream()
			.filter(LogLines.event("request_completed"))
			.toList(), 5);
		assertThat(completed)
			.extracting((line) -> LogLines.text(line, "correlation_id"), (line) -> LogLines.text(line, "method"),
					(line) -> LogLines.text(line, "route"), (line) -> line.get("status").intValue())
			.containsExactlyInAnyOrder(tuple(correlation + "-create", "POST", "/v1/accounts", 201),
					tuple(correlation + "-deposit", "POST", "/v1/deposits", 201),
					tuple(correlation + "-balance", "GET", "/v1/accounts/{id}/balance", 200),
					tuple(correlation + "-401", "GET", null, 401), tuple(correlation + "-404", "GET", null, 404));
		assertThat(completed).allSatisfy((line) -> {
			assertThat(line.get("duration_ms").isIntegralNumber()).isTrue();
			assertThat(line.get("duration_ms").longValue()).isNotNegative();
		});

		List<JsonNode> lines = LogLines.parse(output.getOut());
		assertThat(lines).allSatisfy((line) -> {
			assertThat(line.propertyNames()).contains("timestamp", "level", "service", "version", "correlation_id",
					"event");
			assertThat(LogLines.text(line, "timestamp"))
				.matches("\\d{4}-\\d{2}-\\d{2}T\\d{2}:\\d{2}:\\d{2}\\.\\d{6}Z");
			assertThat(LogLines.text(line, "level")).isIn("debug", "info", "warning", "error");
			assertThat(LogLines.text(line, "service")).isEqualTo("ledger-api");
			assertThat(LogLines.text(line, "version")).isEqualTo(GIT_SHA);
		});
		assertThat(lines).extracting((line) -> String.valueOf(LogLines.text(line, "message")))
			.as("startup is in the capture")
			.anyMatch((message) -> message.startsWith("Starting LogContractTest"))
			.anyMatch((message) -> message.startsWith("Started LogContractTest"));
		assertThat(lines).noneMatch(LogLines.event("version_unknown"));
		assertThat(output.getAll()).as("never logged: API key, idempotency key, bodies, raw path, query string")
			.doesNotContain(EdgeProbe.API_KEY, idempotencyKey, bodyMarker, "73519.42", urlMarker);
	}

	private HttpRequest.Builder request(String path) {
		return HttpRequest.newBuilder(URI.create("http://localhost:" + this.port + path));
	}

	private static HttpRequest.BodyPublisher json(String body) {
		return HttpRequest.BodyPublishers.ofString(body);
	}

	private static HttpResponse<String> send(String correlationId, String apiKey, HttpRequest.Builder request)
			throws Exception {
		return HTTP.send(request.header(CorrelationIdFilter.HEADER, correlationId)
			.header(ApiKeyFilter.HEADER, apiKey)
			.header("Content-Type", "application/json")
			.build(), HttpResponse.BodyHandlers.ofString());
	}

}
