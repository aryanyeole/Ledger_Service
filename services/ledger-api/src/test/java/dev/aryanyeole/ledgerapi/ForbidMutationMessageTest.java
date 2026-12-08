package dev.aryanyeole.ledgerapi;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Arrays;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.postgresql.util.PSQLException;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.testcontainers.postgresql.PostgreSQLContainer;

// Proof (D-158): forbid_mutation() refuses with 23001 and "<table> does not allow <operation>", for
// every table and operation its triggers cover. That set is read from pg_trigger and must equal
// Refused, so a new forbid_mutation trigger can't go untested. Runs as ledger_api_owner, because the
// runtime roles are stopped by grants first (42501, D-037); every attempt is rolled back.
// Failing first (D-038): -Dspring.flyway.target=16.
@Import(TestcontainersConfiguration.class)
@SpringBootTest
class ForbidMutationMessageTest {

	private static final String OWNER = "ledger_api_owner";

	// Named <table>_<operation>. The triggers are statement-level, so they fire for zero rows too.
	enum Refused {

		ENTRIES_UPDATE("UPDATE entries SET amount = amount WHERE false"),
		ENTRIES_DELETE("DELETE FROM entries WHERE false"),
		ENTRIES_TRUNCATE("TRUNCATE entries"),
		TRANSACTIONS_UPDATE("UPDATE transactions SET reference = reference WHERE false"),
		TRANSACTIONS_DELETE("DELETE FROM transactions WHERE false"),
		// BEFORE TRUNCATE triggers fire in list order, CASCADE's tables appended, so transactions' fires first.
		TRANSACTIONS_TRUNCATE("TRUNCATE transactions CASCADE"),
		PAYMENTS_DELETE("DELETE FROM payments WHERE false"),
		PAYMENTS_TRUNCATE("TRUNCATE payments"),
		PROCESSED_MESSAGES_UPDATE("UPDATE processed_messages SET processed_at = processed_at WHERE false"),
		PROCESSED_MESSAGES_DELETE("DELETE FROM processed_messages WHERE false"),
		PROCESSED_MESSAGES_TRUNCATE("TRUNCATE processed_messages"),
		IDEMPOTENCY_KEYS_TRUNCATE("TRUNCATE idempotency_keys");

		final String sql;

		Refused(String sql) {
			this.sql = sql;
		}

		String message() {
			int split = name().lastIndexOf('_');
			return name().substring(0, split).toLowerCase() + " does not allow " + name().substring(split + 1);
		}

	}

	@Autowired
	PostgreSQLContainer postgres;

	@ParameterizedTest(name = "{0}")
	@EnumSource(Refused.class)
	void messageNamesTheTableAndOperation(Refused refused) throws SQLException {
		PSQLException e;
		try (Connection conn = connectAsOwner(); Statement st = conn.createStatement()) {
			try {
				e = catchThrowableOfType(PSQLException.class, () -> st.execute(refused.sql));
			}
			finally {
				conn.rollback();
			}
		}

		assertThat((Throwable) e).as("%s: %s must be rejected by the statement", OWNER, refused.sql).isNotNull();
		assertThat(e.getSQLState()).as("%s: SQLState of %s", OWNER, refused.sql).isEqualTo("23001");
		assertThat(e.getServerErrorMessage().getMessage()).as("%s: message of %s", OWNER, refused.sql)
			.isEqualTo(refused.message());
	}

	// tgtype's event bits: 4 INSERT, 8 DELETE, 16 UPDATE, 32 TRUNCATE.
	@Test
	void everyForbidMutationTriggerIsCovered() throws SQLException {
		Set<String> covered = new TreeSet<>();
		try (Connection conn = connectAsOwner();
				Statement st = conn.createStatement();
				ResultSet rs = st.executeQuery("""
						SELECT c.relname || ' does not allow ' || event.name
						FROM pg_trigger t
						JOIN pg_class c ON c.oid = t.tgrelid
						JOIN (VALUES (4, 'INSERT'), (8, 'DELETE'), (16, 'UPDATE'), (32, 'TRUNCATE')) AS event (bit, name)
						  ON t.tgtype & event.bit <> 0
						WHERE t.tgfoid = 'public.forbid_mutation()'::regprocedure AND NOT t.tgisinternal""")) {
			while (rs.next()) {
				covered.add(rs.getString(1));
			}
		}

		assertThat(covered).as("table and operation of every forbid_mutation trigger")
			.isEqualTo(Arrays.stream(Refused.values()).map(Refused::message).collect(Collectors.toSet()));
	}

	private Connection connectAsOwner() throws SQLException {
		Connection conn = DriverManager.getConnection(this.postgres.getJdbcUrl(), OWNER,
				TestcontainersConfiguration.OWNER_PASSWORD);
		try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery("SELECT current_user")) {
			assertThat(rs.next()).isTrue();
			assertThat(rs.getString(1)).as("current_user").isEqualTo(OWNER);
			conn.setAutoCommit(false);
			return conn;
		}
		catch (SQLException | RuntimeException | Error e) {
			conn.close();
			throw e;
		}
	}

}
