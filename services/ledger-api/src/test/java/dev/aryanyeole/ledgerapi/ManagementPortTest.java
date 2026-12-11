package dev.aryanyeole.ledgerapi;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.List;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.micrometer.metrics.test.autoconfigure.AutoConfigureMetrics;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.SpringBootTest.WebEnvironment;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.boot.test.web.server.LocalManagementPort;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;
import org.testcontainers.containers.GenericContainer;

import io.lettuce.core.RedisClient;
import io.lettuce.core.api.StatefulRedisConnection;

import dev.aryanyeole.ledgerapi.ConcurrentRequestHarness.Response;
import dev.aryanyeole.ledgerapi.api.ApiKeyFilter;
import dev.aryanyeole.ledgerapi.api.CorrelationIdFilter;
import dev.aryanyeole.ledgerapi.api.EdgeProbe;
import dev.aryanyeole.ledgerapi.cache.RedisGateway;

// Actuator on its own port (D-160) and what Prometheus scrapes there (D-161, D-162), on real servers over
// real HTTP. Both caches are on, so their counters exist. @AutoConfigureMetrics: Boot turns metrics export
// off in tests otherwise. Counts are differences between two scrapes.
@Import({ TestcontainersConfiguration.class, RedisTestcontainersConfiguration.class, EdgeProbe.Controller.class })
@AutoConfigureMetrics
@SpringBootTest(webEnvironment = WebEnvironment.RANDOM_PORT, properties = { EdgeProbe.API_KEYS_PROPERTY,
		"ledger.cache.idempotency.enabled=true", "ledger.cache.balance.enabled=true" })
@ExtendWith(OutputCaptureExtension.class)
class ManagementPortTest {

	// The value pom.xml's default-test execution sets.
	private static final String GIT_SHA = "0123456789abcdef0123456789abcdef01234567";

	private static final String TRANSFERS = "/v1/transfers";

	private static final String PROBLEMS = "ledger_api_problems_total";

	private static final HttpClient HTTP = HttpClient.newHttpClient();

	@LocalServerPort
	int port;

	@LocalManagementPort
	int managementPort;

	@Autowired
	RedisGateway gateway;

	@Autowired
	GenericContainer<?> redisTestContainer;

	private ConcurrentRequestHarness harness;

	@BeforeEach
	void setUp() {
		this.harness = new ConcurrentRequestHarness(this.port);
	}

	// --- what each port serves ---

	@Test
	void scrapeNeedsNoKeyAndCarriesTheBuildAndCacheCounters() throws Exception {
		assertThat(this.managementPort).isNotEqualTo(this.port);
		String scrape = scrape();
		assertThat(scrape).contains("ledger_build_info{application=\"ledger-api\",version=\"" + GIT_SHA + "\"} 1");
		for (String counter : List.of("ledger_idempotency_cache_read_total", "ledger_idempotency_cache_populate_total",
				"ledger_balance_cache_read_total", "ledger_balance_cache_populate_total",
				"ledger_balance_cache_invalidation_total", "ledger_db_post_commit_action_total")) {
			assertThat(scrape).contains("\n" + counter + "{application=\"ledger-api\",result=");
		}
	}

	@ParameterizedTest
	@ValueSource(strings = { "/actuator", "/actuator/env", "/actuator/metrics", "/actuator/info", "/actuator/beans",
			"/actuator/configprops", "/actuator/heapdump", "/actuator/loggers", "/actuator/health/db",
			"/v1/transactions" })
	void managementPortServesNothingElse(String path) throws Exception {
		double before = sum(scrape(), PROBLEMS);
		assertThat(get(this.managementPort, path, null).statusCode()).isEqualTo(404);
		assertThat(sum(scrape(), PROBLEMS) - before).as("not an API problem").isZero();
	}

	@Test
	void healthShowsOnlyAStatus() throws Exception {
		for (String group : List.of("liveness", "readiness")) {
			HttpResponse<String> response = get(this.managementPort, "/actuator/health/" + group, null);
			assertThat(response.statusCode()).isEqualTo(200);
			assertThat(response.body()).isEqualTo("{\"status\":\"UP\"}");
		}
		HttpResponse<String> health = get(this.managementPort, "/actuator/health", null);
		assertThat(health.statusCode()).isEqualTo(200);
		assertThat(health.body()).isEqualTo("{\"groups\":[\"liveness\",\"readiness\"],\"status\":\"UP\"}");
	}

	@ParameterizedTest
	@ValueSource(strings = { "/actuator", "/actuator/health", "/actuator/health/liveness", "/actuator/prometheus" })
	void mainPortServesNoActuator(String path) throws Exception {
		assertThat(get(this.port, path, null).statusCode()).as("%s without a key", path).isEqualTo(401);
		assertThat(get(this.port, path, EdgeProbe.API_KEY).statusCode()).as("%s with a key", path).isEqualTo(404);
	}

	// Both requests carry a correlation id. The main port's request_completed line is the marker: once it is
	// there, a line for the earlier scrape would be too.
	@Test
	void scrapesLogNoRequestCompleted(CapturedOutput output) throws Exception {
		String id = "mp-" + UUID.randomUUID();
		HttpResponse<String> scrape = send(request(this.managementPort, "/actuator/prometheus", null)
			.header(CorrelationIdFilter.HEADER, id + "-scrape"));
		assertThat(scrape.statusCode()).isEqualTo(200);
		assertThat(scrape.headers().firstValue(CorrelationIdFilter.HEADER)).isEmpty();
		send(request(this.port, "/v1/transactions", EdgeProbe.API_KEY).header(CorrelationIdFilter.HEADER, id + "-api"));
		assertThat(LogLines.await(() -> LogLines.containing(output.getOut(), id), 1))
			.extracting((line) -> LogLines.text(line, "correlation_id"))
			.containsExactly(id + "-api");
	}

	// --- http.server.requests (D-162) ---

	@Test
	void requestsHaveExactlyTheListedBucketsAndEveryHistogramIsInD162() throws Exception {
		long from = this.harness.createAccount("CUSTOMER");
		long to = this.harness.createAccount("CUSTOMER");
		this.harness.deposit(from, "10.00");
		assertThat(transfer(ConcurrentRequestHarness.newKey(), from, to, "1.00").status()).isEqualTo(201);

		// A response can reach the client just before its request is recorded.
		String route = "status=\"201\",uri=\"" + TRANSFERS + "\"";
		String scrape = scrape();
		for (long deadline = System.nanoTime() + 5_000_000_000L; !scrape.contains(route)
				&& System.nanoTime() < deadline; scrape = scrape()) {
			Thread.sleep(20);
		}
		List<String> buckets = scrape.lines()
			.filter((line) -> line.startsWith("http_server_requests_seconds_bucket{") && line.contains(route))
			.map((line) -> line.replaceAll(".*le=\"([^\"]+)\".*", "$1"))
			.toList();
		assertThat(buckets).containsExactly("0.005", "0.01", "0.025", "0.05", "0.1", "0.25", "0.5", "1.0", "2.5", "5.0",
				"10.0", "+Inf");
		// D-162's histograms so far: requests (T4) and the account lock wait (T5, D-163).
		assertThat(scrape.lines().filter((line) -> line.startsWith("# TYPE ") && line.endsWith(" histogram")))
			.containsExactlyInAnyOrder("# TYPE http_server_requests_seconds histogram",
					"# TYPE ledger_db_lock_wait_seconds histogram");
		assertThat(scrape).doesNotContain("quantile=");
	}

	// --- ledger.api.problems and ledger.db.deadlocks (D-161) ---

	@Test
	void aMissingKeyIsCountedOnce() throws Exception {
		String before = scrape();
		assertThat(get(this.port, "/v1/transactions", null).statusCode()).isEqualTo(401);
		assertOneProblem(before, scrape(), "missing_api_key", 401);
	}

	@Test
	void anUnknownPathIsCountedOnce() throws Exception {
		String before = scrape();
		assertThat(get(this.port, "/v1/no-such-endpoint", EdgeProbe.API_KEY).statusCode()).isEqualTo(404);
		assertOneProblem(before, scrape(), "not_found", 404);
	}

	@Test
	void aProblemThrownByAHandlerIsCountedOnce() throws Exception {
		String before = scrape();
		assertThat(get(this.port, "/v1/accounts/999999999/balance", EdgeProbe.API_KEY).statusCode()).isEqualTo(404);
		assertOneProblem(before, scrape(), "account_not_found", 404);
	}

	// The amount codec's exception, wrapped by Jackson and the message converter; and unreadable JSON.
	@Test
	void aBadBodyIsCountedOnce() throws Exception {
		String before = scrape();
		assertThat(transfer(ConcurrentRequestHarness.newKey(), 1, 2, "1.001").status()).isEqualTo(400);
		String between = scrape();
		assertOneProblem(before, between, "invalid_amount", 400);
		assertThat(this.harness.send(this.harness.post(TRANSFERS, ConcurrentRequestHarness.newKey(), "{".getBytes()))
			.status()).isEqualTo(400);
		assertOneProblem(between, scrape(), "malformed_request", 400);
	}

	@Test
	void aDeadlockIsCountedWithItsProblem() throws Exception {
		String before = scrape();
		assertThat(before).as("registered at startup").contains("\nledger_db_deadlocks_total{");
		assertThat(get(this.port, "/v1/probe/deadlock", EdgeProbe.API_KEY).statusCode()).isEqualTo(500);
		String after = scrape();
		assertThat(sum(after, "ledger_db_deadlocks_total") - sum(before, "ledger_db_deadlocks_total")).isEqualTo(1);
		assertOneProblem(before, after, "internal_error", 500);
	}

	// A stored 422 never reaches ProblemHandler: not for the owner, a replay from the database or one from Redis.
	@Test
	void aStoredProblemIsCountedOncePerResponse() throws Exception {
		long poor = this.harness.createAccount("CUSTOMER");
		long to = this.harness.createAccount("CUSTOMER");
		String key = ConcurrentRequestHarness.newKey();

		String before = scrape();
		assertThat(transfer(key, poor, to, "5.00").status()).isEqualTo(422);
		String owner = scrape();
		assertOneProblem(before, owner, "insufficient_funds", 422);

		flushRedis();
		assertThat(transfer(key, poor, to, "5.00").status()).isEqualTo(422);
		String databaseReplay = scrape();
		assertThat(redisHits(databaseReplay) - redisHits(owner)).as("served by the database").isZero();
		assertOneProblem(owner, databaseReplay, "insufficient_funds", 422);

		// A slow Redis command makes the gateway skip Redis for 1 s, so repeat until Redis serves one. Every
		// response counts once, whoever served it.
		String last = databaseReplay;
		boolean hit = false;
		for (long deadline = System.nanoTime() + 10_000_000_000L; !hit && System.nanoTime() < deadline;) {
			RedisTestSupport.awaitGatewayReady(this.gateway);
			assertThat(transfer(key, poor, to, "5.00").status()).isEqualTo(422);
			String next = scrape();
			assertOneProblem(last, next, "insufficient_funds", 422);
			hit = redisHits(next) - redisHits(last) == 1;
			last = next;
		}
		assertThat(hit).as("a replay served by Redis").isTrue();
	}

	// --- helpers ---

	// Exactly one more problem overall, and it has this code and status.
	private static void assertOneProblem(String before, String after, String code, int status) {
		String[] labels = { "code=\"" + code + "\"", "status=\"" + status + "\"" };
		assertThat(sum(after, PROBLEMS, labels) - sum(before, PROBLEMS, labels)).as("%s %d", code, status).isEqualTo(1);
		assertThat(sum(after, PROBLEMS) - sum(before, PROBLEMS)).as("all problems").isEqualTo(1);
	}

	private static double redisHits(String scrape) {
		return sum(scrape, "ledger_idempotency_cache_read_total", "result=\"hit\"");
	}

	// The sum of a metric's samples that have all the labels; 0 if there are none yet.
	private static double sum(String scrape, String metric, String... labels) {
		Matcher samples = Pattern.compile("^" + metric + "\\{(.*)} (\\S+)$", Pattern.MULTILINE).matcher(scrape);
		double sum = 0;
		while (samples.find()) {
			if (List.of(labels).stream().allMatch(samples.group(1)::contains)) {
				sum += Double.parseDouble(samples.group(2));
			}
		}
		return sum;
	}

	private String scrape() throws Exception {
		HttpResponse<String> response = get(this.managementPort, "/actuator/prometheus", null);
		assertThat(response.statusCode()).as("scrape without X-Api-Key").isEqualTo(200);
		return response.body();
	}

	private Response transfer(String key, long from, long to, String amount) {
		return this.harness.send(this.harness.post(TRANSFERS, key, ("{\"from_account_id\": " + from
				+ ", \"to_account_id\": " + to + ", \"amount\": \"" + amount + "\"}").getBytes()));
	}

	private void flushRedis() {
		RedisClient client = RedisClient.create(RedisTestcontainersConfiguration.patientUri(this.redisTestContainer));
		try (StatefulRedisConnection<String, String> connection = client.connect()) {
			connection.sync().flushall();
		}
		finally {
			client.shutdown();
		}
	}

	private static HttpResponse<String> get(int port, String path, String apiKey) throws Exception {
		return send(request(port, path, apiKey));
	}

	private static HttpRequest.Builder request(int port, String path, String apiKey) {
		HttpRequest.Builder request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path));
		return (apiKey != null) ? request.header(ApiKeyFilter.HEADER, apiKey) : request;
	}

	private static HttpResponse<String> send(HttpRequest.Builder request) throws Exception {
		return HTTP.send(request.build(), HttpResponse.BodyHandlers.ofString());
	}

}
