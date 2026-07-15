package com.forge.infrastructure.messaging.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.forge.core.domain.outbox.OutboxRecord;
import com.forge.core.port.repository.OutboxRepository;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.Duration;
import java.util.List;

/**
 * Outbox Relay — the bridge between the transactional outbox and Kafka.
 *
 * <p>Polls unpublished outbox records and publishes them to Kafka.
 * Uses SELECT ... FOR UPDATE SKIP LOCKED, so multiple relay instances
 * can run concurrently without processing the same record twice.</p>
 *
 * <p>On successful Kafka publish, marks the outbox record as published.
 * On failure, increments the attempt count and logs the error.
 * The record will be retried on the next poll cycle.</p>
 *
 * <p><b>Critical guarantee</b>: Kafka offset commits are separate from DB transactions.
 * The DB marks the record published AFTER Kafka returns success. If the relay crashes
 * between Kafka send and DB update, the record will be resent — at-least-once delivery.</p>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class OutboxRelayScheduler {

    private static final int BATCH_SIZE = 100;

    private final OutboxRepository outboxRepository;
    private final KafkaTemplate<String, byte[]> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private final MeterRegistry meterRegistry;

    /**
     * Runs every 100ms. Processes one batch of up to 100 unpublished records.
     *
     * <p>The delay is intentionally short to minimize the gap between job submission
     * and Kafka publication. Under low load, each cycle processes 0 records (no-op).</p>
     */
    @Scheduled(fixedDelay = 100)
    @Transactional
    public void relay() {
        List<OutboxRecord> batch = outboxRepository.findUnpublishedBatch(BATCH_SIZE);

        if (batch.isEmpty()) {
            return;
        }

        log.debug("Outbox relay processing {} records", batch.size());

        Timer.Sample sample = Timer.start(meterRegistry);

        for (OutboxRecord record : batch) {
            publishOne(record);
        }

        sample.stop(meterRegistry.timer("forge.outbox.relay.latency"));

        meterRegistry.gauge("forge.outbox.pending.count",
                batch.size() < BATCH_SIZE ? 0 : BATCH_SIZE);  // Approximate
    }

    private void publishOne(OutboxRecord record) {
        try {
            byte[] messageBytes = objectMapper.writeValueAsBytes(record.getPayload());

            // Synchronous send — we need the result before marking published
            kafkaTemplate.send(record.getTopic(), record.getPartitionKey(), messageBytes)
                    .get(5, java.util.concurrent.TimeUnit.SECONDS);

            outboxRepository.markPublished(record.getId());

            meterRegistry.counter("forge.outbox.published",
                    "topic", record.getTopic()).increment();

            log.debug("Published outbox record id={} to topic={}", record.getId(), record.getTopic());

        } catch (Exception e) {
            log.error("Failed to publish outbox record id={} to topic={}: {}",
                    record.getId(), record.getTopic(), e.getMessage());

            outboxRepository.incrementPublishAttempt(record.getId(), e.getMessage());

            meterRegistry.counter("forge.outbox.publish_error",
                    "topic", record.getTopic()).increment();
        }
    }

    /**
     * Purge published records older than 24 hours to keep the table lean.
     * Runs once per day at 2 AM.
     */
    @Scheduled(cron = "0 0 2 * * ?")
    @Transactional
    public void purgePublished() {
        java.time.Instant cutoff = java.time.Instant.now().minus(Duration.ofDays(1));
        outboxRepository.deletePublishedBefore(cutoff);
        log.info("Outbox purge complete: deleted records published before {}", cutoff);
    }
}
