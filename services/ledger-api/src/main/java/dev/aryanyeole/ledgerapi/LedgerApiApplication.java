package dev.aryanyeole.ledgerapi;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.ConfigurableApplicationContext;

import dev.aryanyeole.ledgerapi.db.MigrateOnlyEnvironmentPostProcessor;

// Exits explicitly rather than when the JVM happens to go idle (D-083): any startup failure,
// including a failed migration, exits 1 (Boot has already logged it); in migrate-only mode the
// context is closed after Flyway and the process exits with SpringApplication.exit's code (0).
@SpringBootApplication
public class LedgerApiApplication {

	// main() and test contexts both initialize this class before Tomcat accepts a request, which is when
	// it first reads these properties.
	static {
		hardenTomcatLogging();
	}

	public static void main(String[] args) {
		ConfigurableApplicationContext context;
		try {
			context = SpringApplication.run(LedgerApiApplication.class, args);
		}
		catch (RuntimeException ex) {
			System.exit(1);
			return;
		}
		if (MigrateOnlyEnvironmentPostProcessor.isEnabled(context.getEnvironment())) {
			System.exit(SpringApplication.exit(context));
		}
	}

	/**
	 * Turns off Tomcat's logging of invalid requests (BUG-019, D-176): by default its UserDataHelper logs a
	 * malformed header line verbatim, a malformed X-Api-Key included. Not overridable. SUPPRESSION_TIME=0
	 * would turn NONE into INFO_ALL. Http11ProcessorLogFilter covers the DEBUG line that ignores both.
	 */
	static void hardenTomcatLogging() {
		System.setProperty("org.apache.juli.logging.UserDataHelper.CONFIG", "NONE");
		System.clearProperty("org.apache.juli.logging.UserDataHelper.SUPPRESSION_TIME");
	}

}
