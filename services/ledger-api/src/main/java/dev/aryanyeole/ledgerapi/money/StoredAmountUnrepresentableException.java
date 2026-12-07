package dev.aryanyeole.ledgerapi.money;

import java.util.Locale;

// A stored balance or entry amount with non-zero digits past 2 dp: corruption, a 500, never rounded
// (D-056). Thrown only by Money.stored; knows the account so the one ERROR line can name it (D-157).
// Never carries the amount.
public class StoredAmountUnrepresentableException extends RuntimeException {

	/** Where the amount was read from. */
	public enum Source {

		DB, CACHE;

		@Override
		public String toString() {
			return name().toLowerCase(Locale.ROOT);
		}

	}

	private final long accountId;

	private final Source source;

	StoredAmountUnrepresentableException(long accountId, Source source, ArithmeticException cause) {
		super("stored amount of account " + accountId + " has non-zero digits past 2 dp", cause);
		this.accountId = accountId;
		this.source = source;
	}

	public long accountId() {
		return this.accountId;
	}

	public Source source() {
		return this.source;
	}

}
