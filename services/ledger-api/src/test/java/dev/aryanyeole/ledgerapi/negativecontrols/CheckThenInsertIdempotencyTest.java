package dev.aryanyeole.ledgerapi.negativecontrols;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.DynamicTest.dynamicTest;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import javax.sql.DataSource;

import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.SpringBootTest.WebEnvironment;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.boot.web.server.context.WebServerApplicationContext;
import org.springframework.context.annotation.Import;

import dev.aryanyeole.ledgerapi.ConcurrentRequestHarness;
import dev.aryanyeole.ledgerapi.ConcurrentRequestHarness.Response;
import dev.aryanyeole.ledgerapi.ConcurrentRequestHarness.Run;
import dev.aryanyeole.ledgerapi.LedgerTestSupport;
import dev.aryanyeole.ledgerapi.LedgerTestSupport.Totals;
import dev.aryanyeole.ledgerapi.ServerArrivals;
import dev.aryanyeole.ledgerapi.TestcontainersConfiguration;
import dev.aryanyeole.ledgerapi.api.EdgeProbe;

// NEGATIVE CONTROL (D-017) for ConcurrentIdempotentTransferTest: the same harness, gate,
// request shape and amounts against a check-then-insert variant (NaiveTransferController)
// must produce duplicate transfers. If it ever produces exactly one, the harness created no
// real overlap and a green proof would mean nothing. Only idempotency is broken here: every
// duplicate is a balanced posting and balances still equal their entry sums, and the unique
// key still allows one key row, which shows the key alone doesn't prevent duplicates when it
// commits outside the effect's transaction. D-133: the naive controller holds the first request
// to find the key absent until a second has too, so n > 1 shows requests are concurrently in the
// server; it no longer depends on them landing inside the naive race window (BUG-013).
// D-188: this control is the only gate against a serialized harness for every proof that fires
// through ConcurrentRequestHarness (their server overlap is report-only), so it must run in the
// same suite run as they do; scripts\serialized-harness-check.ps1 shows it red when fire() is
// serialized.
@Import({ TestcontainersConfiguration.class, ServerArrivals.Configuration.class, NaiveTransferController.class })
@SpringBootTest(webEnvironment = WebEnvironment.RANDOM_PORT, properties = EdgeProbe.API_KEYS_PROPERTY)
class CheckThenInsertIdempotencyTest {

	@LocalServerPort
	int port;

	@Autowired
	DataSource dataSource;

	@Autowired
	WebServerApplicationContext webServerContext;

	@Autowired
	ServerArrivals arrivals;

	@Autowired
	NaiveTransferController naive;

	// BUG-013's regression test: its CI signature, n = 1 with two requests overlapping at the
	// server, reproduced with no timing. The owner (A) holds after its claim; B is sent only once
	// A is blocked, so B arrives while A is still in flight (both arrive before the first
	// completion) and must still become a duplicate.
	@Test
	void twoRequestsInTheHandlerAtOnceAlwaysDuplicate() throws Exception {
		ConcurrentRequestHarness harness = new ConcurrentRequestHarness(this.port);
		long a = harness.createAccount("CUSTOMER");
		long b = harness.createAccount("CUSTOMER");
		harness.deposit(a, "1000.00");
		String key = ConcurrentRequestHarness.newKey();
		byte[] body = ("{\"from_account_id\": " + a + ", \"to_account_id\": " + b + ", \"amount\": \"10.00\"}")
			.getBytes(StandardCharsets.UTF_8);
		NaiveTransferController.Hold hold = this.naive.arm(key);

		ExecutorService pool = Executors.newSingleThreadExecutor();
		try {
			Future<Response> first = pool.submit(() -> harness.send(harness.post(NaiveTransferController.ROUTE, key, body)));
			assertThat(hold.awaitBlocked(Duration.ofSeconds(30))).as("A blocked in the handler").isTrue();
			Response second = harness.send(harness.post(NaiveTransferController.ROUTE, key, body));
			hold.release();
			Response owner = first.get(30, TimeUnit.SECONDS);

			int n = LedgerTestSupport.transactionIds(this.dataSource, a, "TRANSFER").size();
			ServerArrivals.Overlap server = this.arrivals.overlap(key, 2, new HashSet<>());
			System.out.println("CONCURRENCY control regression serverArrivedBeforeFirstCompletion="
					+ server.arrivedBeforeFirstCompletion() + " requests=" + server.requests() + " transactions=" + n);
			assertThat(List.of(owner.status(), second.status())).as("statuses").containsExactly(201, 201);
			assertThat(server.arrivedBeforeFirstCompletion()).as("both arrived before the first completed").isEqualTo(2);
			assertThat(n).as("two requests in the handler at once: new TRANSFER transactions").isEqualTo(2);
		}
		finally {
			hold.release();
			pool.shutdownNow();
		}
	}

	@TestFactory
	Stream<DynamicTest> naiveIdempotencyLetsDuplicatesThrough() throws Exception {
		System.out.println("CONCURRENCY control config " + ConcurrentRequestHarness.serverLimits(this.dataSource,
				this.webServerContext) + " rounds=" + ConcurrentRequestHarness.rounds());
		ConcurrentRequestHarness harness = new ConcurrentRequestHarness(this.port);
		Set<Integer> seenPorts = new HashSet<>();
		warmUp(harness, seenPorts);
		return IntStream.rangeClosed(1, ConcurrentRequestHarness.rounds())
			.mapToObj((round) -> dynamicTest("round " + round, () -> round(harness, round, seenPorts)));
	}

	// One discarded round on separate accounts and key, through the same route (BUG-003): opens
	// the 100 client connections (a cold round's connects all pass through HttpClient's single
	// selector thread), starts Tomcat's worker threads, fills the Hikari pool and warms the JIT.
	// Measured rounds then reuse those connections (reported per round). Only client
	// exceptions are checked here.
	private void warmUp(ConcurrentRequestHarness harness, Set<Integer> seenPorts) throws Exception {
		long a = harness.createAccount("CUSTOMER");
		long b = harness.createAccount("CUSTOMER");
		harness.deposit(a, "1000.00");
		String key = ConcurrentRequestHarness.newKey();
		byte[] body = ("{\"from_account_id\": " + a + ", \"to_account_id\": " + b + ", \"amount\": \"10.00\"}")
			.getBytes(StandardCharsets.UTF_8);
		Run run = harness.fire(() -> harness.post(NaiveTransferController.ROUTE, key, body));
		ServerArrivals.Overlap server = this.arrivals.overlap(key, ConcurrentRequestHarness.THREADS, seenPorts);
		System.out.println("CONCURRENCY control warmup serverArrivedBeforeFirstCompletion="
				+ server.arrivedBeforeFirstCompletion() + " requests=" + server.requests() + " arrivalSpreadMs=" + server.spreadMillis()
				+ " connections=" + server.connections() + " clientSentBeforeFirst=" + run.sentBeforeFirstResponse()
				+ " peakInFlight=" + run.peakInFlight());
		assertThat(run.responses().stream().filter((r) -> r.exception() != null).map(Response::exception).toList())
			.as("warm-up client exceptions")
			.isEmpty();
	}

	private void round(ConcurrentRequestHarness harness, int round, Set<Integer> seenPorts) throws Exception {
		long a = harness.createAccount("CUSTOMER");
		long b = harness.createAccount("CUSTOMER");
		harness.deposit(a, "1000.00");

		String key = ConcurrentRequestHarness.newKey();
		byte[] body = ("{\"from_account_id\": " + a + ", \"to_account_id\": " + b + ", \"amount\": \"10.00\"}")
			.getBytes(StandardCharsets.UTF_8);
		Run run = harness.fire(() -> harness.post(NaiveTransferController.ROUTE, key, body));

		List<Response> responses = run.responses();
		Set<String> bodies = responses.stream()
			.filter((r) -> r.body() != null)
			.map((r) -> HexFormat.of().formatHex(r.body()))
			.collect(Collectors.toSet());
		List<Long> transfers = LedgerTestSupport.transactionIds(this.dataSource, a, "TRANSFER");
		int n = transfers.size();
		Map<Integer, Long> statuses = responses.stream()
			.collect(Collectors.groupingBy(Response::status, Collectors.counting()));
		ServerArrivals.Overlap server = this.arrivals.overlap(key, ConcurrentRequestHarness.THREADS, seenPorts);
		System.out.println("CONCURRENCY control round=" + round + " processors=" + ConcurrentRequestHarness.processors()
				+ " serverArrivedBeforeFirstCompletion=" + server.arrivedBeforeFirstCompletion() + " requests=" + server.requests() + " arrivalSpreadMs="
				+ server.spreadMillis() + " reusedConnections=" + server.reusedConnections() + "/" + server.connections()
				+ " clientSentBeforeFirst=" + run.sentBeforeFirstResponse() + " peakInFlight=" + run.peakInFlight()
				+ " transactions=" + n + " distinctBodies=" + bodies.size() + " statuses=" + statuses);

		String context = "round " + round;
		assertThat(statuses).as("%s: status counts", context)
			.containsExactly(Map.entry(201, (long) ConcurrentRequestHarness.THREADS));
		// This control's n > 1 (below) is the gate against a serialized harness (D-067, BUG-003, D-188): with
		// D-133's barrier it shows two requests were in the handler at once. The server and client
		// overlap metrics are report-only here.
		assertThat(n).as("%s: harness produced no overlap (new TRANSFER transactions = %d)", context, n)
			.isGreaterThan(1);
		// Exact (D-133): each owner returns Jackson's bytes for its own transfer, and every replay
		// returns the one stored row's JSONB text, which formats the same content differently
		// (D-044: only the real path returns the stored text to its owner too).
		int replays = ConcurrentRequestHarness.THREADS - n;
		assertThat(bodies.size()).as("%s: distinct raw bodies", context).isEqualTo(n + (replays > 0 ? 1 : 0));

		assertThat(LedgerTestSupport.transactionIds(this.dataSource, b, "TRANSFER")).as("%s: TRANSFERs on B", context)
			.isEqualTo(transfers);
		for (long transactionId : transfers) {
			Map<Long, BigDecimal> entries = LedgerTestSupport.entries(this.dataSource, transactionId);
			assertThat(entries).as("%s: entries of %d", context, transactionId)
				.containsExactlyInAnyOrderEntriesOf(Map.of(a, new BigDecimal("-10.0000"), b, new BigDecimal("10.0000")));
			assertThat(entries.values().stream().reduce(BigDecimal.ZERO, BigDecimal::add))
				.as("%s: entry sum of %d", context, transactionId)
				.isEqualByComparingTo("0");
		}
		BigDecimal moved = new BigDecimal("10.00").multiply(BigDecimal.valueOf(n));
		assertTotals(a, new BigDecimal("1000.00").subtract(moved), context);
		assertTotals(b, moved, context);
		assertThat(LedgerTestSupport.keyRowCount(this.dataSource, EdgeProbe.CLIENT_ID, key)).as("%s: key rows", context)
			.isEqualTo(1);
	}

	private void assertTotals(long accountId, BigDecimal expected, String context) throws Exception {
		Totals totals = LedgerTestSupport.totals(this.dataSource, accountId);
		assertThat(totals.balance()).as("%s: account %d balance", context, accountId).isEqualByComparingTo(expected);
		assertThat(totals.entrySum()).as("%s: account %d entry sum", context, accountId)
			.isEqualByComparingTo(totals.balance());
	}

}
