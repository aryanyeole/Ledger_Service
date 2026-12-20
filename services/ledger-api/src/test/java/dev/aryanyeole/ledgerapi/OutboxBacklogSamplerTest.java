package dev.aryanyeole.ledgerapi;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;
import static org.assertj.core.api.Assertions.offset;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.OptionalDouble;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import javax.sql.DataSource;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.micrometer.metrics.test.autoconfigure.AutoConfigureMetrics;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.SpringBootTest.WebEnvironment;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.boot.test.web.server.LocalManagementPort;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.NestedTestConfiguration;
import org.springframework.test.context.NestedTestConfiguration.EnclosingConfiguration;
import org.testcontainers.postgresql.PostgreSQLContainer;

import com.github.dockerjava.api.DockerClient;

import tools.jackson.databind.JsonNode;

import dev.aryanyeole.ledgerapi.outbox.OutboxBacklogSampler;
import dev.aryanyeole.ledgerapi.payments.PaymentsProperties;

// The outbox backlog gauges (D-164) against a real Postgres, read from /actuator/prometheus on the
// management port. Rows are inserted and marked published as the app role, as the API and the relay
// do; each case starts by marking every unpublished row published. Samples are taken by calling
// sampleOnce() (scheduled=false). The statement timeout is 1 s here, so the lock case fails fast.
// Ages are bounded by the time slept after the insert committed (lower) and the time since just
// before it began (upper): created_at is the inserting transaction's start on the DB clock.
// Red evidence (D-051, D-183): remove a drained topic's series instead of zeroing it ->
// drainedTopicGoesToZeroAndStays fails; advance ledger.outbox.backlog.sampled on a failure ->
// Outage fails; take owned from the row's topic instead of config -> otherTopicIsUnowned fails.
@Import(TestcontainersConfiguration.class)
@AutoConfigureMetrics
@SpringBootTest(webEnvironment = WebEnvironment.RANDOM_PORT,
		properties = { "ledger.outbox.backlog.enabled=true", "ledger.outbox.backlog.statement-timeout=1s" })
class OutboxBacklogSamplerTest {

	static final String ROWS = "ledger_outbox_unpublished_rows";

	static final String AGE = "ledger_outbox_oldest_unpublished_age_seconds";

	static final String SAMPLED = "ledger_outbox_backlog_sampled_seconds";

	static final String SAMPLES = "ledger_outbox_backlog_sample_total";

	static final String UNOWNED = "ledger.test.unowned";

	static final HttpClient HTTP = HttpClient.newHttpClient();

	@LocalManagementPort
	int managementPort;

	@Autowired
	DataSource dataSource;

	@Autowired
	OutboxBacklogSampler sampler;

	@Autowired
	PaymentsProperties payments;

	@Autowired
	PostgreSQLContainer postgres;

	@BeforeEach
	void noBacklog() throws Exception {
		publishAll(this.dataSource);
	}

	@Test
	void ownedTopicRowsAndOldestAge() throws Exception {
		long beforeInsert = System.nanoTime();
		insert(this.dataSource, this.payments.topic(), 3);
		Thread.sleep(1_000);

		assertThat(this.sampler.sampleOnce()).as("sample").isTrue();
		double upperBound = (System.nanoTime() - beforeInsert) / 1e9;
		String scrape = scrape(this.managementPort);

		String owned = series(this.payments.topic(), true);
		assertThat(gauge(scrape, ROWS, owned)).as("rows").isEqualTo(3);
		assertThat(gauge(scrape, AGE, owned)).as("oldest age, seconds").isBetween(1.0, upperBound);
		assertThat(gauge(scrape, SAMPLED, "")).as("sampled, seconds")
			.isCloseTo(System.currentTimeMillis() / 1000.0, offset(60.0));
		assertThat(present(scrape, ROWS, series(this.payments.topic(), false))).as("owned=\"false\" twin").isEmpty();
	}

	@Test
	void otherTopicIsUnowned() throws Exception {
		insert(this.dataSource, UNOWNED, 2);

		assertThat(this.sampler.sampleOnce()).as("sample").isTrue();
		String scrape = scrape(this.managementPort);

		assertThat(gauge(scrape, ROWS, series(UNOWNED, false))).as("unowned rows").isEqualTo(2);
		assertThat(gauge(scrape, AGE, series(UNOWNED, false))).as("unowned age").isPositive();
		assertThat(present(scrape, ROWS, series(UNOWNED, true))).as("owned=\"true\" for %s", UNOWNED).isEmpty();
		assertThat(gauge(scrape, ROWS, series(this.payments.topic(), true))).as("owned topic, no rows").isZero();
		assertThat(gauge(scrape, AGE, series(this.payments.topic(), true))).as("owned topic, no age").isZero();
	}

	@Test
	void drainedTopicGoesToZeroAndStays() throws Exception {
		insert(this.dataSource, UNOWNED, 1);
		assertThat(this.sampler.sampleOnce()).as("first sample").isTrue();
		assertThat(gauge(scrape(this.managementPort), ROWS, series(UNOWNED, false))).as("rows before").isEqualTo(1);

		publishAll(this.dataSource);
		assertThat(this.sampler.sampleOnce()).as("second sample").isTrue();
		String scrape = scrape(this.managementPort);

		assertThat(gauge(scrape, ROWS, series(UNOWNED, false))).as("rows after draining").isZero();
		assertThat(gauge(scrape, AGE, series(UNOWNED, false))).as("age after draining").isZero();
	}

	// The read waits on an owner's ACCESS EXCLUSIVE lock until the 1 s JDBC query timeout; pgjdbc cancels it on
	// the server (57014), so the sampler's backend is no longer waiting while the lock is still held.
	@Test
	void aStatementTimeoutIsAFailedSampleThatKeepsTheValues() throws Exception {
		insert(this.dataSource, this.payments.topic(), 1);
		assertThat(this.sampler.sampleOnce()).as("sample before the lock").isTrue();
		String before = scrape(this.managementPort);
		String owned = series(this.payments.topic(), true);

		boolean result;
		long elapsedNanos;
		try (Connection holder = DriverManager.getConnection(this.postgres.getJdbcUrl(), "ledger_api_owner",
				TestcontainersConfiguration.OWNER_PASSWORD)) {
			holder.setAutoCommit(false);
			try (PreparedStatement lock = holder.prepareStatement("LOCK TABLE outbox IN ACCESS EXCLUSIVE MODE")) {
				lock.execute();
			}
			long start = System.nanoTime();
			result = this.sampler.sampleOnce();
			elapsedNanos = System.nanoTime() - start;
			assertThat(blockedOn(holder)).as("backends still waiting on the holder after the sample returned")
				.isZero();
			holder.rollback();
		}
		String after = scrape(this.managementPort);

		assertThat(result).as("sample under the lock").isFalse();
		assertThat(elapsedNanos / 1e9).as("seconds until the sample failed").isBetween(1.0, 10.0);
		assertThat(gauge(after, ROWS, owned)).as("rows kept").isEqualTo(gauge(before, ROWS, owned));
		assertThat(gauge(after, AGE, owned)).as("age kept").isEqualTo(gauge(before, AGE, owned));
		assertThat(gauge(after, SAMPLED, "")).as("sampled kept").isEqualTo(gauge(before, SAMPLED, ""));
		assertThat(gauge(after, SAMPLES, "result=\"failed\"") - gauge(before, SAMPLES, "result=\"failed\""))
			.as("failed samples").isEqualTo(1);
		assertThat(gauge(after, SAMPLES, "result=\"ok\"") - gauge(before, SAMPLES, "result=\"ok\"")).as("ok samples")
			.isZero();

		assertThat(this.sampler.sampleOnce()).as("sample after the lock").isTrue();
	}

	// Postgres paused through Testcontainers' Docker client (D-129), in a context and container of its own. A
	// paused server never sees a cancel, so each failed sample is bounded by the pool's timeouts, lowered here:
	// connectionTimeout 2 s for a borrow, socketTimeout 3 s for a read. The scrape keeps working throughout.
	@Nested
	@NestedTestConfiguration(EnclosingConfiguration.OVERRIDE)
	@Import(TestcontainersConfiguration.class)
	@AutoConfigureMetrics
	@SpringBootTest(webEnvironment = WebEnvironment.RANDOM_PORT,
			properties = { "ledger.outbox.backlog.enabled=true", "spring.datasource.hikari.connection-timeout=2000",
					"spring.datasource.hikari.validation-timeout=1000",
					"spring.datasource.hikari.data-source-properties.socketTimeout=3" })
	@ExtendWith(OutputCaptureExtension.class)
	class Outage {

		@LocalManagementPort
		int managementPort;

		@Autowired
		DataSource dataSource;

		@Autowired
		OutboxBacklogSampler sampler;

		@Autowired
		PaymentsProperties payments;

		@Autowired
		PostgreSQLContainer postgres;

		@Test
		void failuresKeepTheValuesAndLogOncePerStreak(CapturedOutput output) throws Exception {
			String owned = series(this.payments.topic(), true);
			String fresh = scrape(this.managementPort);
			assertThat(gauge(fresh, SAMPLED, "")).as("sampled before the first success").isZero();
			assertThat(present(fresh, ROWS, owned)).as("owned rows before the first success").isEmpty();
			assertThat(gauge(fresh, SAMPLES, "result=\"ok\"")).as("ok samples before the first").isZero();

			insert(this.dataSource, this.payments.topic(), 2);
			assertThat(this.sampler.sampleOnce()).as("sample before the outage").isTrue();
			String before = scrape(this.managementPort);
			double sampledBefore = gauge(before, SAMPLED, "");
			assertThat(gauge(before, ROWS, owned)).as("rows before the outage").isEqualTo(2);
			assertThat(sampledBefore).as("sampled after the first success").isPositive();
			Thread.sleep(10); // the wall clock in seconds has millisecond resolution

			String during;
			docker().pauseContainerCmd(this.postgres.getContainerId()).exec();
			try {
				for (int i = 1; i <= 2; i++) {
					long start = System.nanoTime();
					assertThat(this.sampler.sampleOnce()).as("sample %d during the outage", i).isFalse();
					assertThat((System.nanoTime() - start) / 1e9).as("seconds for failed sample %d", i)
						.isLessThan(20.0);
				}
				during = scrape(this.managementPort);
			}
			finally {
				docker().unpauseContainerCmd(this.postgres.getContainerId()).exec();
			}

			assertThat(gauge(during, ROWS, owned)).as("rows during the outage").isEqualTo(2);
			assertThat(gauge(during, AGE, owned)).as("age during the outage").isEqualTo(gauge(before, AGE, owned));
			assertThat(gauge(during, SAMPLED, "")).as("sampled during the outage").isEqualTo(sampledBefore);
			assertThat(gauge(during, SAMPLES, "result=\"failed\"")).as("failed samples").isEqualTo(2);
			assertThat(events(output, "outbox_backlog_sample_failed")).as("failed lines for one streak")
				.singleElement()
				.satisfies((line) -> {
					assertThat(LogLines.text(line, "level")).isEqualTo("warning");
					assertThat(LogLines.text(line, "exception_class")).isNotBlank();
					assertThat(LogLines.text(line, "stack_trace")).isNotBlank();
				});
			assertThat(events(output, "outbox_backlog_sample_recovered")).as("recovered lines during the outage")
				.isEmpty();

			// The first sample after unpausing may still find a connection the outage broke; it is part of the
			// same streak, and failed_samples counts it.
			awaitSuccess(this.sampler);
			String after = scrape(this.managementPort);
			double failed = gauge(after, SAMPLES, "result=\"failed\"");
			assertThat(failed).as("failed samples in the streak").isGreaterThanOrEqualTo(2);
			assertThat(gauge(after, ROWS, owned)).as("rows after recovery").isEqualTo(2);
			assertThat(gauge(after, SAMPLED, "")).as("sampled after recovery").isGreaterThan(sampledBefore);
			assertThat(events(output, "outbox_backlog_sample_failed")).as("failed lines after recovery").hasSize(1);
			assertThat(events(output, "outbox_backlog_sample_recovered")).as("recovered lines")
				.singleElement()
				.satisfies((line) -> {
					assertThat(LogLines.text(line, "level")).isEqualTo("info");
					assertThat(line.get("failed_samples").asLong()).as("failed_samples").isEqualTo((long) failed);
				});
		}

		private DockerClient docker() {
			return this.postgres.getDockerClient();
		}

	}

	// --- helpers ---

	private static void awaitSuccess(OutboxBacklogSampler sampler) throws InterruptedException {
		long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
		while (System.nanoTime() < deadline) {
			if (sampler.sampleOnce()) {
				return;
			}
			Thread.sleep(200);
		}
		fail("no successful sample within 30 s of unpausing Postgres");
	}

	private static List<JsonNode> events(CapturedOutput output, String event) {
		return LogLines.containing(output.getOut(), event).stream().filter(LogLines.event(event)).toList();
	}

	private static String series(String topic, boolean owned) {
		return "owned=\"" + owned + "\",topic=\"" + topic + "\"";
	}

	// Commits n unpublished rows for the topic as the app role.
	private static void insert(DataSource dataSource, String topic, int n) throws SQLException {
		try (Connection conn = LedgerTestSupport.connectApp(dataSource);
				PreparedStatement ps = conn.prepareStatement("INSERT INTO outbox (topic, message_key, event_type, payload) "
						+ "VALUES (?, 'backlog-test', 'payment.authorized', '{}'::jsonb)")) {
			for (int i = 0; i < n; i++) {
				ps.setString(1, topic);
				assertThat(ps.executeUpdate()).isEqualTo(1);
			}
			conn.commit();
		}
	}

	// Marks every unpublished row published as the app role, as the relay does (the V13 trigger stamps the time).
	private static void publishAll(DataSource dataSource) throws SQLException {
		try (Connection conn = LedgerTestSupport.connectApp(dataSource);
				PreparedStatement ps = conn.prepareStatement("UPDATE outbox SET published_at = now() WHERE published_at IS NULL")) {
			ps.executeUpdate();
			conn.commit();
		}
	}

	// Backends waiting on a lock the holder has, from the holder's own connection.
	private static long blockedOn(Connection holder) throws SQLException {
		try (PreparedStatement ps = holder.prepareStatement(
				"SELECT count(*) FROM pg_stat_activity WHERE pg_backend_pid() = ANY(pg_blocking_pids(pid))");
				ResultSet rs = ps.executeQuery()) {
			assertThat(rs.next()).isTrue();
			return rs.getLong(1);
		}
	}

	// The one sample of the metric whose labels contain these; fails if there is none.
	private static double gauge(String scrape, String metric, String labels) {
		OptionalDouble value = present(scrape, metric, labels);
		assertThat(value).as("%s{%s} in the scrape", metric, labels).isPresent();
		return value.getAsDouble();
	}

	private static OptionalDouble present(String scrape, String metric, String labels) {
		Matcher samples = Pattern.compile("^" + metric + "\\{(.*)} (\\S+)$", Pattern.MULTILINE).matcher(scrape);
		List<Double> found = new ArrayList<>();
		while (samples.find()) {
			if (samples.group(1).contains(labels)) {
				found.add(Double.parseDouble(samples.group(2)));
			}
		}
		assertThat(found).as("%s{%s}", metric, labels).hasSizeLessThanOrEqualTo(1);
		return found.isEmpty() ? OptionalDouble.empty() : OptionalDouble.of(found.get(0));
	}

	private static String scrape(int managementPort) throws Exception {
		HttpResponse<String> response = HTTP.send(
				HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + managementPort + "/actuator/prometheus"))
					.timeout(Duration.ofSeconds(10))
					.build(),
				HttpResponse.BodyHandlers.ofString());
		assertThat(response.statusCode()).isEqualTo(200);
		return response.body();
	}

}
