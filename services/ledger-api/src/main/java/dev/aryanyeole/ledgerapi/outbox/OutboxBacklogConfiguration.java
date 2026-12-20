package dev.aryanyeole.ledgerapi.outbox;

import javax.sql.DataSource;

import org.springframework.boot.autoconfigure.condition.ConditionalOnBooleanProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import dev.aryanyeole.ledgerapi.payments.PaymentsProperties;
import io.micrometer.core.instrument.MeterRegistry;

// The outbox backlog sampler (D-164), with the relay's two switches (D-079, D-126): the sampler
// exists only when ledger.outbox.backlog.enabled is true, its scheduler only when scheduled is true
// as well. The scheduler is nested inside the sampler's configuration, so scheduled=true on its own
// creates nothing. The properties are bound here, unconditionally, so an invalid value fails startup
// even where the sampler is off. @EnableScheduling is SchedulingConfiguration's.
@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(OutboxBacklogProperties.class)
class OutboxBacklogConfiguration {

	@Configuration(proxyBeanMethods = false)
	@ConditionalOnBooleanProperty("ledger.outbox.backlog.enabled")
	static class Sampling {

		@Bean
		OutboxBacklogSampler outboxBacklogSampler(DataSource dataSource, OutboxBacklogProperties properties,
				PaymentsProperties payments, MeterRegistry registry) {
			return new OutboxBacklogSampler(dataSource, properties, payments.topic(), registry);
		}

		@Configuration(proxyBeanMethods = false)
		@ConditionalOnBooleanProperty("ledger.outbox.backlog.scheduled")
		static class Scheduling {

			@Bean
			OutboxBacklogScheduler outboxBacklogScheduler(OutboxBacklogSampler outboxBacklogSampler) {
				return new OutboxBacklogScheduler(outboxBacklogSampler);
			}

		}

	}

}
