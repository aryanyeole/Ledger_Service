package dev.aryanyeole.ledgerapi;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import javax.sql.DataSource;

import org.assertj.core.api.SoftAssertions;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.micrometer.metrics.test.autoconfigure.AutoConfigureMetrics;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.SpringBootTest.WebEnvironment;
import org.springframework.boot.test.web.server.LocalManagementPort;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.NestedTestConfiguration;
import org.springframework.test.context.NestedTestConfiguration.EnclosingConfiguration;

import com.jayway.jsonpath.JsonPath;

import dev.aryanyeole.ledgerapi.ConcurrentRequestHarness.Response;
import dev.aryanyeole.ledgerapi.api.EdgeProbe;
import dev.aryanyeole.ledgerapi.api.ProblemCode;

// The account lock-wait timer (D-163) over real HTTP, read from /actuator/prometheus on the management port.
// Contention comes from an app-role connection holding FOR UPDATE on one account; the request is seen blocked
// on it (pg_blocking_pids, D-052) before the holder lets go. Lower bounds only: CI speed varies. Counts are
// differences between two scrapes.
// Red evidence (D-051): stop the timer before the statement runs -> contendedTransfer's sum and le="0.25"
// assertions fail; don't record 55P03 -> Timeout fails; tag authorize as transfer -> eachOperation fails.
@Import(TestcontainersConfiguration.class)
@AutoConfigureMetrics
@SpringBootTest(webEnvironment = WebEnvironment.RANDOM_PORT, properties = EdgeProbe.API_KEYS_PROPERTY)
class LockWaitTimerTest {

	// D-162's lock-wait boundaries, pinned as a literal (T6 pins the same list in Python).
	static final List<String> BUCKETS = List.of("0.001", "0.0025", "0.005", "0.01", "0.025", "0.05", "0.1", "0.25",
			"0.5", "1.0", "2.5", "5.0", "+Inf");

	static final String METRIC = "ledger_db_lock_wait_seconds";

	static final HttpClient HTTP = HttpClient.newHttpClient();

	@LocalServerPort
	int port;

	@LocalManagementPort
	int managementPort;

	@Autowired
	DataSource dataSource;

	@Test
	void everyLabelCombinationHasTheBucketsFromStartup() throws Exception {
		String scrape = scrape(this.managementPort);
		for (String operation : List.of("deposit", "transfer", "authorize")) {
			for (String outcome : List.of("acquired", "timeout")) {
				String labels = "operation=\"" + operation + "\",outcome=\"" + outcome + "\"";
				assertThat(scrape.lines()
					.filter((line) -> line.startsWith(METRIC + "_bucket{") && line.contains(labels))
					.map((line) -> line.replaceAll(".*le=\"([^\"]+)\".*", "$1"))).as(labels).containsExactlyElementsOf(BUCKETS);
			}
		}
		assertThat(scrape).doesNotContain("quantile=");
	}

	@Test
	void eachOperationRecordsOneAcquiredSampleUnderItsOwnLabel() throws Exception {
		ConcurrentRequestHarness harness = new ConcurrentRequestHarness(this.port);
		long customer = harness.createAccount("CUSTOMER");
		long other = harness.createAccount("CUSTOMER");
		long merchant = harness.createAccount("MERCHANT");

		String before = scrape(this.managementPort);
		harness.deposit(customer, "100.00");
		String afterDeposit = scrape(this.managementPort);
		assertOnlyAcquired(before, afterDeposit, "deposit");

		assertThat(transfer(harness, customer, other, "1.00").status()).isEqualTo(201);
		String afterTransfer = scrape(this.managementPort);
		assertOnlyAcquired(afterDeposit, afterTransfer, "transfer");

		Response authorize = harness.send(harness.post("/v1/payments", ConcurrentRequestHarness.newKey(),
				("{\"customer_account_id\": " + customer + ", \"merchant_account_id\": " + merchant
						+ ", \"amount\": \"10.00\"}").getBytes(StandardCharsets.UTF_8)));
		assertThat(authorize.status()).isEqualTo(201);
		assertOnlyAcquired(afterTransfer, scrape(this.managementPort), "authorize");
	}

	@Test
	void contendedTransferRecordsTheWait() throws Exception {
		ConcurrentRequestHarness harness = new ConcurrentRequestHarness(this.port);
		long from = harness.createAccount("CUSTOMER");
		long to = harness.createAccount("CUSTOMER");
		harness.deposit(from, "10.00");
		String labels = "operation=\"transfer\",outcome=\"acquired\"";

		String before = scrape(this.managementPort);
		CompletableFuture<Response> pending;
		try (Connection holder = holdLock(this.dataSource, to)) {
			pending = CompletableFuture.supplyAsync(() -> transfer(harness, from, to, "1.00"));
			awaitBlockedOn(this.dataSource, backendPid(holder));
			Thread.sleep(300);
			holder.commit();
		}
		assertThat(pending.get(30, TimeUnit.SECONDS).status()).isEqualTo(201);
		String after = scrape(this.managementPort);

		// Soft: a timer that misses the wait fails the sum and the le=0.25 bucket, and both are reported.
		SoftAssertions.assertSoftly((soft) -> {
			soft.assertThat(delta(before, after, "_count", labels)).as("one sample").isEqualTo(1);
			soft.assertThat(delta(before, after, "_sum", labels)).as("seconds waited").isGreaterThanOrEqualTo(0.3);
			soft.assertThat(delta(before, after, "_bucket", labels + ",le=\"0.25\"")).as("le=0.25").isZero();
			soft.assertThat(delta(before, after, "_bucket", labels + ",le=\"5.0\"")).as("le=5.0").isEqualTo(1);
		});
	}

	// lock_timeout 500 ms, in a context of its own.
	@Nested
	@NestedTestConfiguration(EnclosingConfiguration.OVERRIDE)
	@Import(TestcontainersConfiguration.class)
	@AutoConfigureMetrics
	@SpringBootTest(webEnvironment = WebEnvironment.RANDOM_PORT,
			properties = { EdgeProbe.API_KEYS_PROPERTY, "ledger.db.lock-timeout=500ms" })
	class Timeout {

		@LocalServerPort
		int port;

		@LocalManagementPort
		int managementPort;

		@Autowired
		DataSource dataSource;

		@Test
		void aTimedOutTransferIsRecordedAsTimeout() throws Exception {
			ConcurrentRequestHarness harness = new ConcurrentRequestHarness(this.port);
			long from = harness.createAccount("CUSTOMER");
			long to = harness.createAccount("CUSTOMER");
			harness.deposit(from, "10.00");
			String timeout = "operation=\"transfer\",outcome=\"timeout\"";
			String acquired = "operation=\"transfer\",outcome=\"acquired\"";

			String before = scrape(this.managementPort);
			Response response;
			try (Connection holder = holdLock(this.dataSource, to)) {
				CompletableFuture<Response> pending = CompletableFuture.supplyAsync(() -> transfer(harness, from, to, "1.00"));
				awaitBlockedOn(this.dataSource, backendPid(holder));
				// Held until the request has its answer: lock_timeout expires first.
				response = pending.get(30, TimeUnit.SECONDS);
				holder.rollback();
			}
			assertThat(response.status()).isEqualTo(503);
			assertThat((String) JsonPath.read(new String(response.body(), StandardCharsets.UTF_8), "$.code"))
				.isEqualTo(ProblemCode.LOCK_CONTENTION.value());
			String after = scrape(this.managementPort);

			assertThat(delta(before, after, "_count", timeout)).as("one timeout").isEqualTo(1);
			assertThat(delta(before, after, "_sum", timeout)).as("seconds waited").isGreaterThanOrEqualTo(0.5);
			assertThat(delta(before, after, "_count", acquired)).as("no acquired sample").isZero();
		}

	}

	// --- helpers ---

	private static void assertOnlyAcquired(String before, String after, String operation) {
		for (String op : List.of("deposit", "transfer", "authorize")) {
			for (String outcome : List.of("acquired", "timeout")) {
				String labels = "operation=\"" + op + "\",outcome=\"" + outcome + "\"";
				double expected = (op.equals(operation) && outcome.equals("acquired")) ? 1 : 0;
				assertThat(delta(before, after, "_count", labels)).as("%s after a %s", labels, operation)
					.isEqualTo(expected);
			}
		}
	}

	private static Response transfer(ConcurrentRequestHarness harness, long from, long to, String amount) {
		return harness.send(harness.post("/v1/transfers", ConcurrentRequestHarness.newKey(), ("{\"from_account_id\": "
				+ from + ", \"to_account_id\": " + to + ", \"amount\": \"" + amount + "\"}").getBytes(StandardCharsets.UTF_8)));
	}

	// An app-role connection (current_user asserted) holding FOR UPDATE on the account, transaction open.
	private static Connection holdLock(DataSource dataSource, long accountId) throws Exception {
		Connection holder = LedgerTestSupport.connectApp(dataSource);
		try (PreparedStatement ps = holder.prepareStatement("SELECT id FROM accounts WHERE id = ? FOR UPDATE")) {
			ps.setLong(1, accountId);
			try (ResultSet rs = ps.executeQuery()) {
				assertThat(rs.next()).as("holder locked account %d", accountId).isTrue();
			}
		}
		return holder;
	}

	private static int backendPid(Connection conn) throws Exception {
		try (PreparedStatement ps = conn.prepareStatement("SELECT pg_backend_pid()"); ResultSet rs = ps.executeQuery()) {
			assertThat(rs.next()).isTrue();
			return rs.getInt(1);
		}
	}

	// Polls pg_stat_activity on its own app-role connection, a fresh snapshot each time, until exactly one
	// backend is blocked by the holder (D-052).
	private static void awaitBlockedOn(DataSource dataSource, int holderPid) throws Exception {
		long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
		try (Connection poller = LedgerTestSupport.connectApp(dataSource);
				PreparedStatement ps = poller
					.prepareStatement("SELECT count(*) FROM pg_stat_activity WHERE ? = ANY(pg_blocking_pids(pid))")) {
			ps.setInt(1, holderPid);
			while (System.nanoTime() < deadline) {
				try (ResultSet rs = ps.executeQuery()) {
					assertThat(rs.next()).isTrue();
					long blocked = rs.getLong(1);
					poller.rollback();
					if (blocked == 1) {
						return;
					}
				}
				Thread.sleep(10);
			}
		}
		fail("the transfer never blocked on the holder (pid " + holderPid + ") within 10 s");
	}

	private static double delta(String before, String after, String suffix, String labels) {
		return sample(after, suffix, labels) - sample(before, suffix, labels);
	}

	// The one sample of METRIC + suffix whose labels contain these; 0 if absent.
	private static double sample(String scrape, String suffix, String labels) {
		Matcher samples = Pattern.compile("^" + METRIC + suffix + "\\{(.*)} (\\S+)$", Pattern.MULTILINE).matcher(scrape);
		List<Double> found = new java.util.ArrayList<>();
		while (samples.find()) {
			if (samples.group(1).contains(labels)) {
				found.add(Double.parseDouble(samples.group(2)));
			}
		}
		assertThat(found).as("%s%s{%s}", METRIC, suffix, labels).hasSizeLessThanOrEqualTo(1);
		return found.isEmpty() ? 0 : found.get(0);
	}

	private static String scrape(int managementPort) throws Exception {
		HttpResponse<String> response = HTTP.send(
				HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + managementPort + "/actuator/prometheus")).build(),
				HttpResponse.BodyHandlers.ofString());
		assertThat(response.statusCode()).isEqualTo(200);
		return response.body();
	}

}
