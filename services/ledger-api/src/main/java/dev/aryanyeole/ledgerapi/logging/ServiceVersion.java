package dev.aryanyeole.ledgerapi.logging;

import java.util.Map;
import java.util.regex.Pattern;

// The version on every log line (D-156): the OS environment variable GIT_SHA, read once per process.
// One process runs one build, so it never depends on a Spring context or its properties. Anything but
// 7-40 lowercase hex characters is "unknown", with the reason for version_unknown; the value that was
// refused is not kept.
record ServiceVersion(String value, String unknownReason) {

	static final String VARIABLE = "GIT_SHA";

	static final String UNKNOWN = "unknown";

	private static final Pattern SHA = Pattern.compile("[0-9a-f]{7,40}");

	private static final ServiceVersion CURRENT = resolve(System.getenv());

	static ServiceVersion current() {
		return CURRENT;
	}

	static ServiceVersion resolve(Map<String, String> env) {
		String sha = env.get(VARIABLE);
		if (sha == null || sha.isEmpty()) {
			return new ServiceVersion(UNKNOWN, "unset");
		}
		return SHA.matcher(sha).matches() ? new ServiceVersion(sha, null) : new ServiceVersion(UNKNOWN, "invalid");
	}

}
