package dev.aryanyeole.ledgerapi;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.List;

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

// BUG-019, D-176: a malformed X-Api-Key line doesn't put the key in the log (D-049), with Tomcat's
// loggers at their default level or at DEBUG. Raw sockets, because an HTTP client refuses to send such a
// line. Two requests per level: Tomcat's default logs the first at INFO and later
// ones at DEBUG. That the DEBUG filter stays installed is Http11ProcessorLogFilterTest's.
@Import(TestcontainersConfiguration.class)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = EdgeProbe.API_KEYS_PROPERTY)
@ExtendWith(OutputCaptureExtension.class)
class Bug019HeaderLoggingTest {

	private static final String CONFIG = "org.apache.juli.logging.UserDataHelper.CONFIG";

	private static final String SUPPRESSION_TIME = "org.apache.juli.logging.UserDataHelper.SUPPRESSION_TIME";

	private static final List<String> TOMCAT = List.of("org.apache.coyote", "org.apache.tomcat", "org.apache.catalina");

	@LocalServerPort
	int port;

	@Autowired
	LoggingSystem logging;

	// One test, in this order: the INFO phase is used up by the first malformed request a processor sees.
	@Test
	void malformedKeyHeaderIsNotLoggedAtDefaultOrDebug(CapturedOutput output) throws Exception {
		SoftAssertions softly = new SoftAssertions();
		sendMalformed(output, softly, "default level, first request");
		sendMalformed(output, softly, "default level, second request");
		TOMCAT.forEach((logger) -> this.logging.setLogLevel(logger, LogLevel.DEBUG));
		try {
			sendMalformed(output, softly, "Tomcat at DEBUG, first request");
			sendMalformed(output, softly, "Tomcat at DEBUG, second request");
			// Nothing else in Tomcat writes at DEBUG for these requests, so a probe shows that DEBUG is on.
			TOMCAT.forEach((logger) -> LogFactory.getLog(logger + ".Bug019Probe").debug("probe"));
		}
		finally {
			TOMCAT.forEach((logger) -> this.logging.setLogLevel(logger, null));
		}
		softly.assertThat(LogLines.containing(output.getOut(), ".Bug019Probe"))
			.as("DEBUG lines from Tomcat's logging reach the log")
			.hasSize(TOMCAT.size())
			.allMatch((line) -> "debug".equals(LogLines.text(line, "level")));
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

	private String send(String request) throws Exception {
		try (Socket socket = new Socket("localhost", this.port)) {
			socket.setSoTimeout(10_000);
			socket.getOutputStream().write(request.getBytes(StandardCharsets.US_ASCII));
			return new String(socket.getInputStream().readAllBytes(), StandardCharsets.ISO_8859_1);
		}
	}

}
