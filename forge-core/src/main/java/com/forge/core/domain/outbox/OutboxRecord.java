package com.forge.core.domain.outbox;

import com.fasterxml.jackson.databind.JsonNode;
import lombok.Builder;
import lombok.Value;

import java.time.Instant;
import java.util.UUID;

/**
 * A record in the transactional outbox table.
 *
 * <p>When a job is submitted, Forge writes BOTH the job record and an OutboxRecord
 * in a single ACID database transaction. The Outbox Relay polls unpublished records
 * and publishes them to Kafka, guaranteeing at-least-once Kafka delivery even if
 * the service crashes between the DB write and the Kafka send.</p>
 *
 * <p>This pattern eliminates the dual-write problem: either both exist, or neither does.</p>
 */
@Value
@Builder(toBuilder = true)
public class OutboxRecord {

    /** Auto-incremented surrogate key for FIFO ordering. */
    Long id;

    UUID jobId;

    /** Target Kafka topic (e.g. "forge.jobs.high"). */
    String topic;

    /**
     * Kafka message key used for partition assignment.
     * Format: "{namespace}:{jobType}" — ensures namespace ordering within a partition.
     */
    String partitionKey;

    /** Full job dispatch payload serialised as JSON. */
    JsonNode payload;

    boolean published;
    Instant publishedAt;
    int publishAttemptCount;
    String lastPublishError;

    Instant createdAt;
}
