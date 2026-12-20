package dev.aryanyeole.ledgerapi.outbox;

import org.springframework.scheduling.annotation.Scheduled;

// Drives the backlog sampler (D-164): fixed delay, so samples never overlap. sampleOnce never
// throws; a failed sample is counted and logged there, and the next tick tries again. Exists only
// when ledger.outbox.backlog.scheduled is true as well as enabled; tests call sampleOnce() directly.
public class OutboxBacklogScheduler {

	private final OutboxBacklogSampler sampler;

	public OutboxBacklogScheduler(OutboxBacklogSampler sampler) {
		this.sampler = sampler;
	}

	@Scheduled(fixedDelayString = "${ledger.outbox.backlog.interval:5s}")
	public void tick() {
		this.sampler.sampleOnce();
	}

}
