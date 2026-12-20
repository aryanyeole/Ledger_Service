package dev.aryanyeole.ledgerapi.outbox;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

import javax.sql.DataSource;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;

import dev.aryanyeole.ledgerapi.logging.LogEvent;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;

// The outbox backlog gauges (D-164, D-022). One read-only statement per sample, outside any
// transaction (autocommit) and never at scrape time: the gauges only read what the last successful
// sample stored, so a scrape works when the pool is exhausted or the database is down. The statement
// runs on this class's own JdbcTemplate, whose query timeout (ledger.outbox.backlog.statement-timeout)
// pgjdbc enforces by cancelling it on the server (57014); a paused server never sees the cancel, so
// there D-132's socketTimeout bounds the read and Hikari's connectionTimeout the borrow.
//
// owned = "true" iff the topic is ledger.payments.topic, from config, never from row data. The owned
// topic's two series exist from the first successful sample, even at 0 rows, so an alert can tell no
// backlog from no data; other topics appear once seen. A topic that drains goes to 0 and is never
// removed. A failed sample changes no gauge, including ledger.outbox.backlog.sampled (the wall clock
// in seconds at the last success, 0 before the first), and logs one WARN per failure streak.
public class OutboxBacklogSampler {

	private static final Logger log = LoggerFactory.getLogger(OutboxBacklogSampler.class);

	// Ages on the DB clock, in microseconds. created_at defaults to now(), the inserting
	// transaction's start, so it is never after clock_timestamp().
	static final String SQL = """
			SELECT topic, count(*) AS row_count,
			       (extract(epoch FROM clock_timestamp() - min(created_at)) * 1000000)::bigint AS oldest_age_us
			FROM outbox
			WHERE published_at IS NULL
			GROUP BY topic""";

	private record Backlog(long rows, long oldestAgeMicros) {

		static final Backlog EMPTY = new Backlog(0, 0);

	}

	private record Series(AtomicLong rows, AtomicLong oldestAgeMicros) {

		void set(Backlog backlog) {
			this.rows.set(backlog.rows());
			this.oldestAgeMicros.set(backlog.oldestAgeMicros());
		}

	}

	private final JdbcTemplate jdbc;

	private final String ownedTopic;

	private final MeterRegistry registry;

	private final Map<String, Series> series = new ConcurrentHashMap<>();

	private final AtomicLong sampledMillis = new AtomicLong();

	private final Counter ok;

	private final Counter failed;

	// Guarded by this: sampleOnce is synchronized.
	private long failedStreak;

	public OutboxBacklogSampler(DataSource dataSource, OutboxBacklogProperties properties, String ownedTopic,
			MeterRegistry registry) {
		this.jdbc = new JdbcTemplate(dataSource);
		this.jdbc.setQueryTimeout(properties.statementTimeoutSeconds());
		this.ownedTopic = ownedTopic;
		this.registry = registry;
		Gauge.builder("ledger.outbox.backlog.sampled", this.sampledMillis, (millis) -> millis.get() / 1000.0)
			.description("Wall clock at the last successful outbox backlog sample; 0 before the first")
			.baseUnit("seconds")
			.register(registry);
		this.ok = sampleCounter("ok");
		this.failed = sampleCounter("failed");
	}

	/** One sample; true if it succeeded. Never throws: a failure is counted and logged. */
	public synchronized boolean sampleOnce() {
		List<Map.Entry<String, Backlog>> rows;
		try {
			rows = this.jdbc.query(SQL, (rs, n) -> Map.entry(rs.getString("topic"),
					new Backlog(rs.getLong("row_count"), rs.getLong("oldest_age_us"))));
		}
		catch (RuntimeException ex) {
			this.failed.increment();
			if (this.failedStreak++ == 0) {
				LogEvent.OUTBOX_BACKLOG_SAMPLE_FAILED.emit(log, ex, "exception_class", ex.getClass().getName());
			}
			return false;
		}
		Map<String, Backlog> current = new HashMap<>();
		rows.forEach((row) -> current.put(row.getKey(), row.getValue()));
		current.putIfAbsent(this.ownedTopic, Backlog.EMPTY);
		current.forEach((topic, backlog) -> seriesFor(topic).set(backlog));
		this.series.forEach((topic, known) -> {
			if (!current.containsKey(topic)) {
				known.set(Backlog.EMPTY);
			}
		});
		this.sampledMillis.set(System.currentTimeMillis());
		this.ok.increment();
		if (this.failedStreak > 0) {
			LogEvent.OUTBOX_BACKLOG_SAMPLE_RECOVERED.emit(log, "failed_samples", this.failedStreak);
			this.failedStreak = 0;
		}
		return true;
	}

	private Series seriesFor(String topic) {
		return this.series.computeIfAbsent(topic, (name) -> {
			String owned = String.valueOf(name.equals(this.ownedTopic));
			Series created = new Series(new AtomicLong(), new AtomicLong());
			Gauge.builder("ledger.outbox.unpublished.rows", created.rows(), AtomicLong::doubleValue)
				.description("Unpublished outbox rows for the topic at the last successful sample")
				.tags("topic", name, "owned", owned)
				.register(this.registry);
			Gauge.builder("ledger.outbox.oldest.unpublished.age", created.oldestAgeMicros(),
					(micros) -> micros.get() / 1_000_000.0)
				.description("Age of the topic's oldest unpublished outbox row at the last successful sample; 0 when none")
				.baseUnit("seconds")
				.tags("topic", name, "owned", owned)
				.register(this.registry);
			return created;
		});
	}

	private Counter sampleCounter(String result) {
		return Counter.builder("ledger.outbox.backlog.sample")
			.description("Outbox backlog samples by result")
			.tag("result", result)
			.register(this.registry);
	}

}
