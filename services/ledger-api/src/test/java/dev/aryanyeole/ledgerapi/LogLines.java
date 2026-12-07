package dev.aryanyeole.ledgerapi;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Predicate;
import java.util.function.Supplier;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

// Captured log output as JSON lines (D-156).
public final class LogLines {

	private static final JsonMapper JSON = JsonMapper.builder().build();

	private LogLines() {
	}

	/** Every line of output; fails on one that isn't a JSON object. */
	public static List<JsonNode> parse(String output) {
		List<JsonNode> lines = new ArrayList<>();
		output.lines().forEach((line) -> {
			assertThat(line).as("a stdout line").startsWith("{").endsWith("}");
			lines.add(JSON.readTree(line));
		});
		return lines;
	}

	/** The JSON lines that contain text, skipping anything else (other output in a shared capture). */
	public static List<JsonNode> containing(String output, String text) {
		return output.lines().filter((line) -> line.startsWith("{") && line.contains(text)).map(JSON::readTree).toList();
	}

	public static List<JsonNode> errors(String output) {
		return parse(output).stream().filter((line) -> "error".equals(text(line, "level"))).toList();
	}

	public static Predicate<JsonNode> event(String name) {
		return (line) -> name.equals(text(line, "event"));
	}

	/** A key's string value, or null if it is absent, null or not a string. */
	public static String text(JsonNode line, String key) {
		JsonNode value = line.get(key);
		return (value != null && value.isString()) ? value.stringValue() : null;
	}

	/** Polls: a response can reach a real HTTP client just before its request_completed line is written. */
	public static List<JsonNode> await(Supplier<List<JsonNode>> lines, int count) throws InterruptedException {
		long deadline = System.nanoTime() + 5_000_000_000L;
		while (lines.get().size() < count && System.nanoTime() < deadline) {
			Thread.sleep(20);
		}
		return lines.get();
	}

}
