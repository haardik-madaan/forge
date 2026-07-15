package com.forge.infrastructure.persistence.adapter;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.forge.core.domain.job.Job;
import com.forge.core.domain.job.JobStatus;
import com.forge.core.domain.job.Priority;
import com.forge.core.domain.job.RetryPolicy;
import com.forge.core.port.repository.JobRepository;
import com.forge.infrastructure.persistence.entity.JobEntity;
import com.forge.infrastructure.persistence.jpa.JobJpaRepository;
import lombok.RequiredArgsConstructor;
import lombok.SneakyThrows;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.*;

/**
 * Adapter implementing the {@link JobRepository} port using Spring Data JPA.
 *
 * <p>This class is the only place where domain objects are converted to/from JPA entities.
 * All mapping is inline (no MapStruct here) for maximum clarity and auditability.</p>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class JobRepositoryImpl implements JobRepository {

    private final JobJpaRepository jpaRepository;
    private final ObjectMapper objectMapper;

    @Override
    public Job save(Job job) {
        JobEntity entity = toEntity(job);
        JobEntity saved = jpaRepository.save(entity);
        return toDomain(saved);
    }

    @Override
    public Optional<Job> findById(UUID id) {
        return jpaRepository.findById(id).map(this::toDomain);
    }

    @Override
    public Optional<Job> findByIdempotencyKey(String namespace, String idempotencyKey) {
        return jpaRepository.findByNamespaceIdAndIdempotencyKey(namespace, idempotencyKey)
                .map(this::toDomain);
    }

    @Override
    public List<Job> findByNamespaceAndStatus(String namespace, Set<JobStatus> statuses, int limit) {
        List<String> statusStrings = statuses.stream().map(Enum::name).toList();
        return jpaRepository.findByNamespaceIdAndStatusIn(namespace, statusStrings).stream()
                .limit(limit)
                .map(this::toDomain)
                .toList();
    }

    @Override
    public List<Job> findDueRetryJobs(Instant asOf, int limit) {
        return jpaRepository.findDueRetryJobs(asOf, limit).stream()
                .map(this::toDomain)
                .toList();
    }

    @Override
    public List<Job> findDueScheduledJobs(Instant asOf, int limit) {
        return jpaRepository.findDueScheduledJobs(asOf, limit).stream()
                .map(this::toDomain)
                .toList();
    }

    @Override
    public List<Job> findRunningJobsByWorkerId(String workerId) {
        return jpaRepository.findByCurrentWorkerIdAndStatus(workerId, "RUNNING").stream()
                .map(this::toDomain)
                .toList();
    }

    @Override
    public List<Job> findExpiredJobs(Instant asOf, int limit) {
        return jpaRepository.findExpiredJobs(asOf, limit).stream()
                .map(this::toDomain)
                .toList();
    }

    @Override
    public int countActiveJobsByNamespace(String namespace) {
        return jpaRepository.countActiveByNamespace(namespace);
    }

    @Override
    public void deleteById(UUID id) {
        jpaRepository.deleteById(id);
    }

    // ─── Mapping ─────────────────────────────────────────────────────────────

    private JobEntity toEntity(Job job) {
        return JobEntity.builder()
                .id(job.getId())
                .idempotencyKey(job.getIdempotencyKey())
                .namespaceId(job.getNamespace())
                .type(job.getType())
                .status(job.getStatus().name())
                .priority(job.getPriority().name())
                .payload(job.getPayload())
                .maxAttempts(job.getMaxAttempts())
                .attemptCount(job.getAttemptCount())
                .retryPolicy(serializeRetryPolicy(job.getRetryPolicy()))
                .nextAttemptAt(job.getNextAttemptAt())
                .correlationId(job.getCorrelationId())
                .parentJobId(job.getParentJobId())
                .scheduleId(job.getScheduleId())
                .currentWorkerId(job.getCurrentWorkerId())
                .currentWorkerHost(job.getCurrentWorkerHost())
                .scheduledAt(job.getScheduledAt())
                .startedAt(job.getStartedAt())
                .completedAt(job.getCompletedAt())
                .expiresAt(job.getExpiresAt())
                .tags(job.getTags())
                .createdAt(job.getCreatedAt())
                .updatedAt(job.getUpdatedAt())
                .build();
    }

    private Job toDomain(JobEntity e) {
        return Job.builder()
                .id(e.getId())
                .idempotencyKey(e.getIdempotencyKey())
                .namespace(e.getNamespaceId())
                .type(e.getType())
                .status(JobStatus.valueOf(e.getStatus()))
                .priority(Priority.valueOf(e.getPriority()))
                .payload(e.getPayload())
                .maxAttempts(e.getMaxAttempts())
                .attemptCount(e.getAttemptCount())
                .retryPolicy(deserializeRetryPolicy(e.getRetryPolicy()))
                .nextAttemptAt(e.getNextAttemptAt())
                .correlationId(e.getCorrelationId())
                .parentJobId(e.getParentJobId())
                .scheduleId(e.getScheduleId())
                .currentWorkerId(e.getCurrentWorkerId())
                .currentWorkerHost(e.getCurrentWorkerHost())
                .scheduledAt(e.getScheduledAt())
                .startedAt(e.getStartedAt())
                .completedAt(e.getCompletedAt())
                .expiresAt(e.getExpiresAt())
                .tags(e.getTags() != null ? e.getTags() : Map.of())
                .createdAt(e.getCreatedAt())
                .updatedAt(e.getUpdatedAt())
                .build();
    }

    @SneakyThrows
    private com.fasterxml.jackson.databind.JsonNode serializeRetryPolicy(RetryPolicy policy) {
        if (policy == null) return null;
        return objectMapper.valueToTree(policy);
    }

    @SneakyThrows
    private RetryPolicy deserializeRetryPolicy(com.fasterxml.jackson.databind.JsonNode node) {
        if (node == null) return RetryPolicy.DEFAULT;
        return objectMapper.treeToValue(node, RetryPolicy.class);
    }
}
