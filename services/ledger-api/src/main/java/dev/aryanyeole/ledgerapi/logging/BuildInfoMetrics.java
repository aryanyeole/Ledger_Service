package dev.aryanyeole.ledgerapi.logging;

import org.springframework.stereotype.Component;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.MeterBinder;

// ledger_build_info{version} = 1 (D-161): the version on every log line (D-156), as a series.
@Component
class BuildInfoMetrics implements MeterBinder {

	@Override
	public void bindTo(MeterRegistry registry) {
		Gauge.builder("ledger.build.info", () -> 1)
			.description("Always 1; the version label is the running build")
			.tag("version", ServiceVersion.current().value())
			.register(registry);
	}

}
