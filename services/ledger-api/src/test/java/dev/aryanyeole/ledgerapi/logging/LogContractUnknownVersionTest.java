package dev.aryanyeole.ledgerapi.logging;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;

import tools.jackson.databind.JsonNode;

import dev.aryanyeole.ledgerapi.LogLines;

// A process without GIT_SHA (D-156): every line says "unknown" and startup warns exactly once. The
// version is per process, so this runs only in pom.xml's log-version-unknown Surefire execution; alone:
// .\mvnw.cmd test-compile surefire:test@log-version-unknown. The application is an empty one with the
// real application.yml, formatter and listener: the version needs no database.
@ExtendWith(OutputCaptureExtension.class)
class LogContractUnknownVersionTest {

	static class Empty {

	}

	@Test
	void everyLineIsUnknownWithOneStartupWarning(CapturedOutput output) {
		assertThat(System.getenv("GIT_SHA")).as("GIT_SHA: run this through surefire:test@log-version-unknown")
			.isNullOrEmpty();
		new SpringApplicationBuilder(Empty.class).web(WebApplicationType.NONE).run().close();

		List<JsonNode> lines = LogLines.parse(output.getOut());
		assertThat(lines).as("startup lines").hasSizeGreaterThan(1).allSatisfy((line) -> {
			assertThat(LogLines.text(line, "service")).isEqualTo("ledger-api");
			assertThat(LogLines.text(line, "version")).isEqualTo("unknown");
		});
		assertThat(lines.stream().filter(LogLines.event("version_unknown"))).singleElement().satisfies((line) -> {
			assertThat(LogLines.text(line, "level")).isEqualTo("warning");
			assertThat(LogLines.text(line, "reason")).isEqualTo("unset");
		});
	}

}
