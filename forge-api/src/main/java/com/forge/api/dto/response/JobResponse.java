package com.forge.api.dto.response;

import com.forge.application.job.SubmitJobUseCase;
import com.forge.core.domain.job.Job;
import com.forge.core.domain.job.JobStatus;
import lombok.Builder;
import lombok.Value;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

/**
 * Response DTO for job queries and submissions.
 */
@Value
@Builder
public class JobResponse {

    UUID jobId;
    String namespace;
    String type;
    String status;
    String priority;
    int attemptCount;
    int maxAttempts;
    String correlationId;
    String currentWorkerId;
    Map<String, String> tags;
    Instant scheduledAt;
    Instant startedAt;
    Instant completedAt;
    Instant expiresAt;
    Instant createdAt;
    Instant updatedAt;

    /** Present only in submit responses. */
    Boolean idempotent;

    public static JobResponse fromJob(Job job) {
        return JobResponse.builder()
                .jobId(job.getId())
                .namespace(job.getNamespace())
                .type(job.getType())
                .status(job.getStatus().name())
                .priority(job.getPriority().name())
                .attemptCount(job.getAttemptCount())
                .maxAttempts(job.getMaxAttempts())
                .correlationId(job.getCorrelationId())
                .currentWorkerId(job.getCurrentWorkerId())
                .tags(job.getTags())
                .scheduledAt(job.getScheduledAt())
                .startedAt(job.getStartedAt())
                .completedAt(job.getCompletedAt())
                .expiresAt(job.getExpiresAt())
                .createdAt(job.getCreatedAt())
                .updatedAt(job.getUpdatedAt())
                .build();
    }

    public static JobResponse fromSubmitResponse(SubmitJobUseCase.Response response) {
        return JobResponse.builder()
                .jobId(response.getJobId())
                .status(response.getStatus().name())
                .idempotent(response.isIdempotent())
                .build();
    }
}
