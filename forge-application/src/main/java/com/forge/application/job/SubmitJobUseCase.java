package com.forge.application.job;

import com.fasterxml.jackson.databind.JsonNode;
import com.forge.core.domain.job.Job;
import com.forge.core.domain.job.JobStatus;
import com.forge.core.domain.job.Priority;
import com.forge.core.domain.job.RetryPolicy;
import com.forge.core.domain.namespace.Namespace;
import com.forge.core.domain.outbox.OutboxRecord;
import com.forge.core.exception.NamespaceNotFoundException;
import com.forge.core.port.messaging.JobEventPublisher;
import com.forge.core.port.repository.JobRepository;
import com.forge.core.port.repository.NamespaceRepository;
import com.forge.core.port.repository.OutboxRepository;
import com.forge.application.namespace.QuotaEnforcer;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.Builder;
import lombok.RequiredArgsConstructor;
import lombok.Value;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/**
 * Use case: submit a new job to Forge for asynchronous execution.
 *
 * <p>This is the most critical write path in Forge. The implementation guarantees:</p>
 * <ul>
 *   <li><b>Atomicity</b>: Job record and outbox record are written in a single DB transaction</li>
 *   <li><b>Idempotency</b>: Duplicate submissions with the same idempotency key return the existing job</li>
 *   <li><b>Quota enforcement</b>: Rate limits and concurrency limits are checked before persisting</li>
 *   <li><b>No Kafka coupling</b>: This use case does NOT write to Kafka directly. The Outbox Relay does.</li>
 * </ul>
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class SubmitJobUseCase {

    private final JobRepository jobRepository;
    private final OutboxRepository outboxRepository;
    private final NamespaceRepository namespaceRepository;
    private final QuotaEnforcer quotaEnforcer;
    private final JobEventPublisher eventPublisher;
    private final MeterRegistry meterRegistry;

    /**
     * Submits a new job. Returns the job ID and initial status.
     *
     * <p>This method is transactional: if any step fails, both the job and outbox
     * records are rolled back, leaving no orphaned state.</p>
     *
     * @throws NamespaceNotFoundException if the namespace does not exist
     * @throws com.forge.core.exception.QuotaExceededException if quota is violated
     */
    @Transactional
    public Response execute(Command command) {

        // 1. Resolve namespace (validates it exists and is active)
        Namespace namespace = namespaceRepository.findById(command.namespace())
                .orElseThrow(() -> new NamespaceNotFoundException(command.namespace()));

        if (!namespace.isActive()) {
            throw new IllegalStateException("Namespace '%s' is suspended or archived"
                    .formatted(command.namespace()));
        }

        // 2. Idempotency check — BEFORE quota enforcement to return fast for duplicates
        if (command.idempotencyKey() != null) {
            Optional<Job> existing = jobRepository.findByIdempotencyKey(
                    command.namespace(), command.idempotencyKey());
            if (existing.isPresent()) {
                log.debug("Idempotent submit for key={} → existing jobId={}",
                        command.idempotencyKey(), existing.get().getId());
                return Response.idempotent(existing.get());
            }
        }

        // 3. Enforce quotas
        byte[] payloadBytes = command.payload() != null
                ? command.payload().toString().getBytes()
                : new byte[0];
        quotaEnforcer.enforce(namespace, command.priority(), payloadBytes);

        // 4. Build the Job aggregate
        Priority priority = command.priority() != null ? command.priority() : Priority.NORMAL;
        RetryPolicy retryPolicy = command.retryPolicy() != null
                ? command.retryPolicy()
                : namespace.getDefaultRetryPolicy();

        JobStatus initialStatus = command.scheduledAt() != null
                ? JobStatus.SCHEDULED
                : JobStatus.PENDING;

        Job job = Job.builder()
                .id(UUID.randomUUID())
                .idempotencyKey(command.idempotencyKey())
                .namespace(command.namespace())
                .type(command.type())
                .status(initialStatus)
                .priority(priority)
                .payload(command.payload())
                .maxAttempts(command.maxAttempts() > 0 ? command.maxAttempts() : retryPolicy.getMaxAttempts())
                .attemptCount(0)
                .retryPolicy(retryPolicy)
                .correlationId(command.correlationId())
                .parentJobId(command.parentJobId())
                .scheduledAt(command.scheduledAt())
                .tags(command.tags() != null ? command.tags() : Map.of())
                .createdAt(Instant.now())
                .updatedAt(Instant.now())
                .expiresAt(command.expiresAt())
                .build();

        // 5. Build outbox record (only for PENDING — SCHEDULED jobs are published later)
        OutboxRecord outbox = null;
        if (initialStatus == JobStatus.PENDING) {
            outbox = OutboxRecord.builder()
                    .jobId(job.getId())
                    .topic(priority.getTopicName())
                    .partitionKey(command.namespace() + ":" + command.type())
                    .payload(command.payload())
                    .published(false)
                    .publishAttemptCount(0)
                    .createdAt(Instant.now())
                    .build();
        }

        // 6. Persist BOTH atomically in a single transaction
        Job saved = jobRepository.save(job);
        if (outbox != null) {
            outboxRepository.save(outbox);
        }

        // 7. Emit domain event (non-transactional — best-effort)
        try {
            eventPublisher.publishJobSubmitted(saved);
        } catch (Exception e) {
            log.warn("Failed to publish JobSubmittedEvent for jobId={}: {}", saved.getId(), e.getMessage());
        }

        // 8. Record metrics
        meterRegistry.counter("forge.job.submitted",
                "namespace", command.namespace(),
                "job_type", command.type(),
                "priority", priority.name()).increment();

        log.info("Job submitted: id={} type={} namespace={} priority={} status={}",
                saved.getId(), command.type(), command.namespace(), priority, initialStatus);

        return Response.created(saved);
    }

    // ─── Command & Response ───────────────────────────────────────────────────

    @Builder
    public record Command(
            String namespace,
            String type,
            JsonNode payload,
            Priority priority,
            int maxAttempts,
            RetryPolicy retryPolicy,
            String idempotencyKey,
            String correlationId,
            UUID parentJobId,
            Instant scheduledAt,
            Instant expiresAt,
            Map<String, String> tags
    ) {}

    @Value
    @Builder
    public static class Response {
        UUID jobId;
        JobStatus status;
        boolean idempotent;

        static Response created(Job job) {
            return Response.builder()
                    .jobId(job.getId())
                    .status(job.getStatus())
                    .idempotent(false)
                    .build();
        }

        static Response idempotent(Job job) {
            return Response.builder()
                    .jobId(job.getId())
                    .status(job.getStatus())
                    .idempotent(true)
                    .build();
        }
    }
}
