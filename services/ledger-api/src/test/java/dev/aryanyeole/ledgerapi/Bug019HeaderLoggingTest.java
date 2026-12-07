package dev.aryanyeole.ledgerapi;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.UUID;

import org.apache.juli.logging.Log;
import org.apache.juli.logging.LogFactory;
import org.assertj.core.api.SoftAssertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.logging.LogLevel;
import org.springframework.boot.logging.LoggingSystem;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;

import dev.aryanyeole.ledgerapi.api.EdgeProbe;

// BUG-019, D-176: the API key is never logged (D-049), from a malformed X-Api-Key line or a valid request,
// with Tomcat's and Spring web's loggers at their default level, DEBUG or TRACE. Tomcat doesn't log bodies
// or idempotency keys either; Spring web does at DEBUG and TRACE, which the log contract allows (D-156).
// Raw sockets, because an HTTP client refuses to send a malformed line. Two malformed requests per level:
// Tomcat's default logs the first at INFO and later ones at DEBUG. That the filter stays installed is
// TomcatRequestDataLogFilterTest's.
@Import(TestcontainersConfiguration.class)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = EdgeProbe.API_KEYS_PROPERTY)
@ExtendWith(OutputCaptureExtension.class)
class Bug019HeaderLoggingTest {

	private static final String CONFIG = "org.apache.juli.logging.UserDataHelper.CONFIG";

	private static final String SUPPRESSION_TIME = "org.apache.juli.logging.UserDataHelper.SUPPRESSION_TIME";

	private static final List<String> LOGGERS = List.of("org.apache.coyote", "org.apache.tomcat", "org.apache.catalina",
			"org.springframework.web");

	@LocalServerPort
	int port;

	@Autowired
	LoggingSystem logging;

	// One test, in this order: the INFO phase is used up by the first malformed request a processor sees.
	@Test
	void apiKeyIsNeverLoggedAndTomcatNeverLogsRequestData(CapturedOutput output) throws Exception {
		SoftAssertions softly = new SoftAssertions();
		sendMalformed(output, softly, "default level, first request");
		sendMalformed(output, softly, "default level, second request");
		for (LogLevel level : List.of(LogLevel.DEBUG, LogLevel.TRACE)) {
			int start = output.getOut().length();
			LOGGERS.forEach((logger) -> this.logging.setLogLevel(logger, level));
			try {
				sendMalformed(output, softly, level + ", first request");
				sendMalformed(output, softly, level + ", second request");
				sendValid(output, softly, level + ", valid request");
				// Shows that the level really is on, through Tomcat's own logging API.
				LOGGERS.forEach((logger) -> probe(LogFactory.getLog(logger + ".Bug019Probe"), level));
			}
			finally {
				LOGGERS.forEach((logger) -> this.logging.setLogLevel(logger, null));
			}
			softly.assertThat(LogLines.containing(output.getOut().substring(start), ".Bug019Probe"))
				.as("%s: probe lines in the log", level)
				.hasSize(LOGGERS.size());
		}
		softly.assertAll();
	}

	// SUPPRESSION_TIME=0 would make Tomcat ignore NONE and log everything at INFO.
	@Test
	void hardeningOverridesAnyConfiguredValue() {
		System.setProperty(CONFIG, "INFO_ALL");
		System.setProperty(SUPPRESSION_TIME, "0");
		try {
			LedgerApiApplication.hardenTomcatLogging();
			assertThat(System.getProperty(CONFIG)).as(CONFIG).isEqualTo("NONE");
			assertThat(System.getProperty(SUPPRESSION_TIME)).as(SUPPRESSION_TIME).isNull();
		}
		finally {
			System.setProperty(CONFIG, "NONE");
			System.clearProperty(SUPPRESSION_TIME);
		}
	}

	private void sendMalformed(CapturedOutput output, SoftAssertions softly, String name) throws Exception {
		int start = output.getAll().length();
		String response = send("GET /v1/transactions HTTP/1.1\r\nHost: localhost\r\nX-Api-Key : " + EdgeProbe.API_KEY
				+ "\r\nConnection: close\r\n\r\n");
		softly.assertThat(response).as("%s: response", name)
			.startsWith("HTTP/1.1 400 ")
			.doesNotContain(EdgeProbe.API_KEY);
		softly.assertThat(output.getAll().substring(start).lines().filter((line) -> line.contains(EdgeProbe.API_KEY)))
			.as("%s: log lines with the key", name)
			.isEmpty();
	}

	// The marker is in the body and in the Idempotency-Key. The response echoes the body's, so only the log
	// is checked for it.
	private void sendValid(CapturedOutput output, SoftAssertions softly, String name) throws Exception {
		String marker = "bug019-body-" + UUID.randomUUID();
		String body = "{\"name\": \"" + marker + "\", \"type\": \"CUSTOMER\"}";
		int start = output.getAll().length();
		String response = send("POST /v1/accounts HTTP/1.1\r\nHost: localhost\r\nX-Api-Key: " + EdgeProbe.API_KEY
				+ "\r\nIdempotency-Key: k-" + marker
				+ "\r\nContent-Type: application/json\r\nContent-Length: " + body.length()
				+ "\r\nConnection: close\r\n\r\n" + body);
		softly.assertThat(response).as("%s: response", name)
			.startsWith("HTTP/1.1 201 ")
			.doesNotContain(EdgeProbe.API_KEY);
		String logged = output.getAll().substring(start);
		softly.assertThat(logged.lines().filter((line) -> line.contains(EdgeProbe.API_KEY)))
			.as("%s: log lines with the key", name)
			.isEmpty();
		softly.assertThat(LogLines.containing(logged, marker))
			.as("%s: Tomcat's log lines with the marker", name)
			.noneMatch((line) -> String.valueOf(LogLines.text(line, "logger")).startsWith("org.apache"));
	}

	private static void probe(Log log, LogLevel level) {
		if (level == LogLevel.TRACE) {
			log.trace("probe");
		}
		else {
			log.debug("probe");
		}
	}

	private String send(String request) throws Exception {
		try (Socket socket = new Socket("localhost", this.port)) {
			socket.setSoTimeout(10_000);
			socket.getOutputStream().write(request.getBytes(StandardCharsets.US_ASCII));
			return new String(socket.getInputStream().readAllBytes(), StandardCharsets.ISO_8859_1);
		}
	}

}
