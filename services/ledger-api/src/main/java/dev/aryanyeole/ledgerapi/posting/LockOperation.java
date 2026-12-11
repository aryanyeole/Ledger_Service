package dev.aryanyeole.ledgerapi.posting;

import java.util.Locale;

// The posting that takes account locks: the operation label of ledger.db.lock.wait (D-163).
public enum LockOperation {

	DEPOSIT, TRANSFER, AUTHORIZE;

	/** The label value: "deposit", "transfer", "authorize". */
	public String value() {
		return name().toLowerCase(Locale.ROOT);
	}

}
