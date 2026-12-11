package dev.aryanyeole.ledgerapi.posting;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;

import org.springframework.beans.factory.ObjectProvider;
import org.springframework.dao.DataAccessException;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;

import dev.aryanyeole.ledgerapi.api.ProblemCode;
import dev.aryanyeole.ledgerapi.api.StoredOutcomeException;
import dev.aryanyeole.ledgerapi.db.DbErrors;
import dev.aryanyeole.ledgerapi.db.LockContention;
import dev.aryanyeole.ledgerapi.db.WriteTransactions;

// Ledger postings (spec §6.1 steps 4-6). Callers run inside WriteTransactions: lock first,
// check what they need on the locked rows, then post. Invariants:
//  - Accounts are locked in ascending id order in one statement (invariant 4, D-007), so two
//    postings over the same accounts can never wait on each other in a cycle.
//  - Entries and their transactions row are written in the same transaction, and the
//    deferred trigger checks they sum to 0 at COMMIT (invariant 1). The Java sum check only
//    fails faster; the database is the authority.
//  - Money is BigDecimal throughout (invariant 3).
// A lock timeout on the account lock is contention: 503 lock_contention, not stored (D-050).
// 40P01 and 23514 (no_overdraft, the balance trigger) are never caught or retried: both are
// bugs and surface as 500 (D-007, D-058).
// Balance cache (D-142, D-147, D-151): with an invalidator present (balance cache on, invalidation
// on), every posting registers one invalidation of the accounts it touched as a WriteTransactions
// post-commit action; it runs only if the transaction commits, after the connection is back in the
// pool. A D-064 rollback to the savepoint after the posting still invalidates: one harmless miss.
// Lock-wait timer (D-163): lock() is the only place postings take account locks, so it times its one
// statement, from just before it is sent until it returns (acquired) or raises 55P03 (timeout). Other
// failures aren't recorded. Recording is in memory: no network call inside the transaction (invariant 5).
@Service
public class PostingService {

	static final String INVALIDATION_ACTION = "balance-invalidation";

	static final String LOCK_WAIT = "ledger.db.lock.wait";

	// D-162's lock-wait boundaries; the cap equals the default lock_timeout (D-050).
	static final Duration[] LOCK_WAIT_BUCKETS = { Duration.ofMillis(1), Duration.ofNanos(2_500_000),
			Duration.ofMillis(5), Duration.ofMillis(10), Duration.ofMillis(25), Duration.ofMillis(50),
			Duration.ofMillis(100), Duration.ofMillis(250), Duration.ofMillis(500), Duration.ofSeconds(1),
			Duration.ofMillis(2500), Duration.ofSeconds(5) };

	private final JdbcClient jdbc;

	private final WriteTransactions transactions;

	private final BalanceCacheInvalidator invalidator;

	private final Map<LockOperation, Timer> acquired = new EnumMap<>(LockOperation.class);

	private final Map<LockOperation, Timer> timedOut = new EnumMap<>(LockOperation.class);

	public PostingService(JdbcClient jdbc, WriteTransactions transactions,
			ObjectProvider<BalanceCacheInvalidator> invalidator, MeterRegistry meterRegistry) {
		this.jdbc = jdbc;
		this.transactions = transactions;
		this.invalidator = invalidator.getIfAvailable();
		// Every label combination exists from startup.
		for (LockOperation operation : LockOperation.values()) {
			this.acquired.put(operation, lockWaitTimer(meterRegistry, operation, "acquired"));
			this.timedOut.put(operation, lockWaitTimer(meterRegistry, operation, "timeout"));
		}
	}

	private static Timer lockWaitTimer(MeterRegistry meterRegistry, LockOperation operation, String outcome) {
		return Timer.builder(LOCK_WAIT)
			.description("Duration of a posting's account-lock statement, until it returns or raises 55P03")
			.tag("operation", operation.value())
			.tag("outcome", outcome)
			.serviceLevelObjectives(LOCK_WAIT_BUCKETS)
			.register(meterRegistry);
	}

	public record LockedAccount(long id, String type, BigDecimal balance, boolean allowNegative) {
	}

	/** Accounts locked FOR UPDATE by this transaction, by id. */
	public record LockedAccounts(Map<Long, LockedAccount> byId) {

		public LockedAccount get(long id) {
			return this.byId.get(id);
		}

	}

	/** One entry: amount leaves (negative) or arrives at (positive) the account (D-003). */
	public record Leg(long accountId, BigDecimal amount) {
	}

	public record Posted(long transactionId, OffsetDateTime createdAt) {
	}

	/** Id of the seeded system:external account (D-048); a plain read. Deposits then lock it. */
	public long externalAccountId() {
		return systemAccountId("system:external");
	}

	/** Id of the seeded system:escrow account (D-048); a plain read that takes no lock (D-075). */
	public long escrowAccountId() {
		return systemAccountId("system:escrow");
	}

	private long systemAccountId(String name) {
		return this.jdbc.sql("SELECT id FROM accounts WHERE name = :name")
			.param("name", name)
			.query(Long.class)
			.optional()
			.orElseThrow(() -> new IllegalStateException(name + " account is missing"));
	}

	/**
	 * Locks the distinct ids in ascending order, in one statement, timed as {@code operation} (D-163).
	 * Missing ids -> stored 404; the statement returned, so it is recorded as acquired.
	 */
	public LockedAccounts lock(LockOperation operation, Collection<Long> accountIds) {
		Long[] ids = new TreeSet<>(accountIds).toArray(Long[]::new);
		// Positional: a named array parameter would be expanded into a list, not bound as bigint[].
		var statement = this.jdbc
			.sql("SELECT id, type, balance, allow_negative FROM accounts WHERE id = ANY(?) ORDER BY id FOR UPDATE")
			.param((Object) ids)
			.query((rs, rowNum) -> new LockedAccount(rs.getLong("id"), rs.getString("type"),
					rs.getBigDecimal("balance"), rs.getBoolean("allow_negative")));
		List<LockedAccount> rows;
		long started = System.nanoTime();
		try {
			rows = statement.list();
		}
		catch (DataAccessException ex) {
			if (DbErrors.isLockTimeout(ex)) {
				this.timedOut.get(operation).record(System.nanoTime() - started, TimeUnit.NANOSECONDS);
				throw new LockContention();
			}
			throw ex;
		}
		this.acquired.get(operation).record(System.nanoTime() - started, TimeUnit.NANOSECONDS);
		Map<Long, LockedAccount> byId = new TreeMap<>();
		rows.forEach((row) -> byId.put(row.id(), row));
		if (byId.size() != ids.length) {
			throw new StoredOutcomeException(HttpStatus.NOT_FOUND, ProblemCode.ACCOUNT_NOT_FOUND,
					missingAccountsDetail(ids, byId));
		}
		return new LockedAccounts(byId);
	}

	// The detail is stored and replayed with the 404, so it must be deterministic: missing ids
	// in ascending order ("No account with id 7." / "No accounts with ids 7, 9.").
	private static String missingAccountsDetail(Long[] sortedIds, Map<Long, LockedAccount> found) {
		List<String> missing = Arrays.stream(sortedIds)
			.filter((id) -> !found.containsKey(id))
			.map(String::valueOf)
			.toList();
		return (missing.size() == 1) ? "No account with id " + missing.get(0) + "."
				: "No accounts with ids " + String.join(", ", missing) + ".";
	}

	/**
	 * Funds check, then the transactions row, entries and balance updates, each in ascending
	 * account id. Every leg's account must be in {@code locked}.
	 */
	public Posted post(LockedAccounts locked, String kind, List<Leg> legs, String reference,
			String correlationId) {
		Map<Long, BigDecimal> deltas = new TreeMap<>();
		for (Leg leg : legs) {
			if (locked.get(leg.accountId()) == null) {
				throw new IllegalArgumentException("account " + leg.accountId() + " is not locked");
			}
			deltas.merge(leg.accountId(), leg.amount(), BigDecimal::add);
		}
		BigDecimal sum = deltas.values().stream().reduce(BigDecimal.ZERO, BigDecimal::add);
		if (legs.size() < 2 || sum.signum() != 0) {
			throw new IllegalArgumentException("legs must be at least two and sum to 0, got " + sum);
		}

		deltas.forEach((accountId, delta) -> {
			LockedAccount account = locked.get(accountId);
			if (!account.allowNegative() && account.balance().add(delta).signum() < 0) {
				throw new StoredOutcomeException(HttpStatus.UNPROCESSABLE_CONTENT, ProblemCode.INSUFFICIENT_FUNDS,
						"Insufficient funds in the source account.");
			}
		});

		Posted posted = this.jdbc
			.sql("INSERT INTO transactions (kind, reference, correlation_id) VALUES (:kind, :reference, :correlation) "
					+ "RETURNING id, created_at")
			.param("kind", kind)
			.param("reference", reference)
			.param("correlation", correlationId)
			.query((rs, rowNum) -> new Posted(rs.getLong("id"), rs.getObject("created_at", OffsetDateTime.class)))
			.single();
		if (this.invalidator != null) {
			List<Long> touched = List.copyOf(deltas.keySet());
			this.transactions.afterCommit(INVALIDATION_ACTION, () -> this.invalidator.invalidate(touched));
		}

		legs.stream().sorted(Comparator.comparingLong(Leg::accountId)).forEach((leg) -> this.jdbc
			.sql("INSERT INTO entries (transaction_id, account_id, amount) VALUES (:transaction, :account, :amount)")
			.param("transaction", posted.transactionId())
			.param("account", leg.accountId())
			.param("amount", leg.amount())
			.update());

		deltas.forEach((accountId, delta) -> this.jdbc
			.sql("UPDATE accounts SET balance = balance + :delta WHERE id = :id")
			.param("delta", delta)
			.param("id", accountId)
			.update());

		return posted;
	}

}
