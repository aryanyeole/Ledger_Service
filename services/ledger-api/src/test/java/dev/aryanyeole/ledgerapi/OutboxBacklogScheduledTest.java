package dev.aryanyeole.ledgerapi;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.List;
import java.util.Properties;

import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.config.YamlPropertiesFactoryBean;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.Import;
import org.springframework.core.env.Environment;
import org.springframework.core.io.ClassPathResource;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;
import org.springframework.scheduling.config.FixedDelayTask;
import org.springframework.scheduling.config.ScheduledTask;
import org.springframework.scheduling.config.ScheduledTaskHolder;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;

import dev.aryanyeole.ledgerapi.outbox.OutboxBacklogSampler;
import dev.aryanyeole.ledgerapi.outbox.OutboxBacklogScheduler;

// The backlog sampler's switches (D-164, as D-079 and D-126). Scheduled: enabled=true and scheduled=true with
// the relay and the purge off, so the shared @EnableScheduling (D-127) is active through the backlog switch
// alone; the tick is a fixed-delay task at ledger.outbox.backlog.interval, on a three-thread scheduler, and
// ledger.outbox.backlog.sampled advances with no direct call. Absent: the test properties turn both switches
// off, so no sampler, scheduler or scheduled task exists; the main config, read directly, turns both on.
class OutboxBacklogScheduledTest {

	private static final String TICK = OutboxBacklogScheduler.class.getName() + ".tick";

	@Nested
	@Import(TestcontainersConfiguration.class)
	@SpringBootTest(properties = { "ledger.outbox.backlog.enabled=true", "ledger.outbox.backlog.scheduled=true",
			"ledger.outbox.backlog.interval=200ms" })
	class Scheduled {

		@Autowired
		ApplicationContext context;

		@Autowired
		MeterRegistry registry;

		@Test
		void samplesOnItsOwnAtTheConfiguredInterval() throws Exception {
			assertThat(this.context.getBeanNamesForType(OutboxBacklogSampler.class)).hasSize(1);
			assertThat(this.context.getBeanNamesForType(OutboxBacklogScheduler.class)).hasSize(1);
			assertThat(backlogTicks(this.context)).singleElement()
				.extracting(FixedDelayTask::getIntervalDuration)
				.isEqualTo(Duration.ofMillis(200));
			assertThat(this.context.getBean(ThreadPoolTaskScheduler.class).getScheduledThreadPoolExecutor()
				.getCorePoolSize()).as("scheduler threads").isEqualTo(3);

			Gauge sampled = this.registry.get("ledger.outbox.backlog.sampled").gauge();
			double first = awaitAbove(sampled, 0);
			awaitAbove(sampled, first);
		}

		// Polls for up to 10 s; returns the first value above floor.
		private static double awaitAbove(Gauge gauge, double floor) throws InterruptedException {
			long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
			while (gauge.value() <= floor && System.nanoTime() < deadline) {
				Thread.sleep(20);
			}
			assertThat(gauge.value()).as("ledger.outbox.backlog.sampled, no direct call").isGreaterThan(floor);
			return gauge.value();
		}

	}

	// Same annotations as DbRolePrivilegesTest, so this reuses that cached context and container.
	@Nested
	@Import(TestcontainersConfiguration.class)
	@SpringBootTest
	class Absent {

		@Autowired
		ApplicationContext context;

		@Autowired
		Environment environment;

		@Test
		void noSamplerSchedulerOrScheduledTasksWithoutOptIn() {
			for (Class<?> type : List.of(OutboxBacklogSampler.class, OutboxBacklogScheduler.class,
					ScheduledTaskHolder.class)) {
				assertThat(this.context.getBeanNamesForType(type)).as("beans of type %s", type.getSimpleName()).isEmpty();
			}
			assertThat(this.environment.getProperty("ledger.outbox.backlog.enabled")).isEqualTo("false");
			assertThat(this.environment.getProperty("ledger.outbox.backlog.scheduled")).isEqualTo("false");
		}

		@Test
		void mainConfigEnablesAndSchedulesTheSampler() {
			YamlPropertiesFactoryBean yaml = new YamlPropertiesFactoryBean();
			yaml.setResources(new ClassPathResource("application.yml"));
			Properties main = yaml.getObject();
			assertThat(main).isNotNull();
			assertThat(String.valueOf(main.get("ledger.outbox.backlog.enabled"))).isEqualTo("true");
			assertThat(String.valueOf(main.get("ledger.outbox.backlog.scheduled"))).isEqualTo("true");
		}

	}

	// Fixed-delay tasks whose runnable is OutboxBacklogScheduler.tick (see IdempotencyKeyPurgeScheduledTest).
	private static List<FixedDelayTask> backlogTicks(ApplicationContext context) {
		return context.getBeansOfType(ScheduledTaskHolder.class)
			.values()
			.stream()
			.flatMap((holder) -> holder.getScheduledTasks().stream())
			.map(ScheduledTask::getTask)
			.filter((task) -> TICK.equals(task.getRunnable().toString()))
			.map((task) -> {
				assertThat(task).as("backlog tick task type").isInstanceOf(FixedDelayTask.class);
				return (FixedDelayTask) task;
			})
			.toList();
	}

}
