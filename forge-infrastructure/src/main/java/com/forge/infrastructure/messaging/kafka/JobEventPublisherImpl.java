package com.forge.infrastructure.messaging.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.forge.core.domain.job.Job;
import com.forge.core.domain.outbox.OutboxRecord;
import com.forge.core.port.messaging.JobEventPublisher;
import com.forge.core.port.repository.OutboxRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

/**
 * Implementation of {@link JobEventPublisher} using the transactional outbox pattern.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class JobEventPublisherImpl implements JobEventPublisher {

    private final OutboxRepository outboxRepository;
    private final ObjectMapper objectMapper;

    private static final String LIFECYCLE_TOPIC = "forge.events.job-lifecycle";

    @Override
    public void publishJobSubmitted(Job job) {
        Map<String, Object> event = buildBaseEvent(job, "JOB_SUBMITTED", "SUBMITTED");
        saveOutbox(job, event);
    }

    @Override
    public void publishJobQueued(Job job) {
        Map<String, Object> event = buildBaseEvent(job, "JOB_QUEUED", "QUEUED");
        saveOutbox(job, event);
    }

    @Override
    public void publishJobStarted(Job job) {
        Map<String, Object> event = buildBaseEvent(job, "JOB_STARTED", "RUNNING");
        saveOutbox(job, event);
    }

    @Override
    public void publishJobCompleted(Job job) {
        Map<String, Object> event = buildBaseEvent(job, "JOB_COMPLETED", "COMPLETED");
        saveOutbox(job, event);
    }

    @Override
    public void publishJobFailed(Job job, String errorMessage, String errorClass) {
        Map<String, Object> event = buildBaseEvent(job, "JOB_FAILED", "FAILED");
        Map<String, Object> errorDetails = new LinkedHashMap<>();
        errorDetails.put("errorMessage", errorMessage);
        errorDetails.put("errorClass", errorClass);
        errorDetails.put("retryable", job.getAttemptCount() < job.getMaxAttempts());
        errorDetails.put("nextRetryAt", job.getNextAttemptAt() != null ? job.getNextAttemptAt().toString() : null);
        event.put("errorDetails", errorDetails);
        saveOutbox(job, event);
    }

    @Override
    public void publishJobRetryScheduled(Job job) {
        Map<String, Object> event = buildBaseEvent(job, "JOB_RETRY_SCHEDULED", "RETRYING");
        saveOutbox(job, event);
    }

    @Override
    public void publishJobDead(Job job, String reason) {
        Map<String, Object> event = buildBaseEvent(job, "JOB_DEAD", "DEAD");
        Map<String, Object> errorDetails = new LinkedHashMap<>();
        errorDetails.put("errorMessage", reason);
        errorDetails.put("retryable", false);
        event.put("errorDetails", errorDetails);
        saveOutbox(job, event);
    }

    @Override
    public void publishJobCancelled(Job job, String reason) {
        Map<String, Object> event = buildBaseEvent(job, "JOB_CANCELLED", "CANCELLED");
        Map<String, Object> errorDetails = new LinkedHashMap<>();
        errorDetails.put("errorMessage", reason);
        event.put("errorDetails", errorDetails);
        saveOutbox(job, event);
    }

    @Override
    public void publishJobExpired(Job job) {
        Map<String, Object> event = buildBaseEvent(job, "JOB_EXPIRED", "EXPIRED");
        saveOutbox(job, event);
    }

    @Override
    public void publishJobTimedOut(Job job, String workerId) {
        Map<String, Object> event = buildBaseEvent(job, "JOB_TIMED_OUT", "TIMED_OUT");
        Map<String, Object> errorDetails = new LinkedHashMap<>();
        errorDetails.put("errorMessage", "Job execution timed out on worker " + workerId);
        event.put("errorDetails", errorDetails);
        saveOutbox(job, event);
    }

    private Map<String, Object> buildBaseEvent(Job job, String eventType, String currentStatus) {
        Map<String, Object> event = new LinkedHashMap<>();
        event.put("eventId", "evt-" + UUID.randomUUID().toString().substring(0, 8));
        event.put("eventType", eventType);
        event.put("jobId", job.getId().toString());
        event.put("namespace", job.getNamespace());
        event.put("jobType", job.getType());
        event.put("priority", job.getPriority().name());
        event.put("workerId", job.getCurrentWorkerId());
        event.put("workerHost", job.getCurrentWorkerHost());
        event.put("attemptNumber", job.getAttemptCount());
        event.put("previousStatus", getPreviousStatus(eventType));
        event.put("currentStatus", currentStatus);
        event.put("correlationId", job.getCorrelationId());
        if (job.getStartedAt() != null) {
            long duration = java.time.Duration.between(job.getStartedAt(), Instant.now()).toMillis();
            event.put("durationMs", duration);
        } else {
            event.put("durationMs", null);
        }
        event.put("errorDetails", null);
        event.put("occurredAt", Instant.now().toString());
        event.put("schemaVersion", "1");
        return event;
    }

    private String getPreviousStatus(String eventType) {
        return switch (eventType) {
            case "JOB_SUBMITTED" -> "NONE";
            case "JOB_QUEUED" -> "SUBMITTED";
            case "JOB_STARTED" -> "QUEUED";
            case "JOB_COMPLETED" -> "RUNNING";
            case "JOB_FAILED" -> "RUNNING";
            case "JOB_RETRY_SCHEDULED" -> "FAILED";
            case "JOB_DEAD" -> "FAILED";
            case "JOB_CANCELLED" -> "RUNNING";
            case "JOB_EXPIRED" -> "RUNNING";
            case "JOB_TIMED_OUT" -> "RUNNING";
            default -> "UNKNOWN";
        };
    }

    private void saveOutbox(Job job, Map<String, Object> event) {
        OutboxRecord record = OutboxRecord.builder()
                .jobId(job.getId())
                .topic(LIFECYCLE_TOPIC)
                .partitionKey(job.getNamespace() + ":" + job.getType())
                .payload(objectMapper.valueToTree(event))
                .published(false)
                .createdAt(Instant.now())
                .build();
        outboxRepository.save(record);
        log.debug("Enqueued lifecycle event {} for job {} in outbox", event.get("eventType"), job.getId());
    }
}
