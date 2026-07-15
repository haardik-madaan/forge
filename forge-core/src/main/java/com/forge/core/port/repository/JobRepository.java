package com.forge.core.port.repository;

import com.forge.core.domain.job.Job;
import com.forge.core.domain.job.JobStatus;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/**
 * Repository port for the {@link Job} aggregate.
 *
 * <p>This interface lives in the domain layer. Implementations live in the infrastructure layer.
 * The domain and application layers depend only on this interface — never on JPA or any ORM.</p>
 */
public interface JobRepository {

    Job save(Job job);

    Optional<Job> findById(UUID id);

    Optional<Job> findByIdempotencyKey(String namespace, String idempotencyKey);

    List<Job> findByNamespaceAndStatus(String namespace, Set<JobStatus> statuses, int limit);

    /**
     * Finds jobs in RETRYING status whose next_attempt_at has elapsed.
     * Used by the Retry Engine to re-queue due jobs.
     * Uses SELECT ... FOR UPDATE SKIP LOCKED to support multiple concurrent engines.
     */
    List<Job> findDueRetryJobs(Instant asOf, int limit);

    /**
     * Finds jobs in SCHEDULED state whose scheduled_at time has elapsed.
     * Used by the Scheduler to transition them to PENDING.
     */
    List<Job> findDueScheduledJobs(Instant asOf, int limit);

    /**
     * Finds RUNNING jobs assigned to a specific worker.
     * Used by Heartbeat Monitor to reclaim orphaned jobs.
     */
    List<Job> findRunningJobsByWorkerId(String workerId);

    /**
     * Finds non-terminal jobs whose expires_at has passed.
     */
    List<Job> findExpiredJobs(Instant asOf, int limit);

    /**
     * Count of active (QUEUED + RUNNING) jobs for a namespace.
     * Used for concurrency quota enforcement.
     */
    int countActiveJobsByNamespace(String namespace);

    void deleteById(UUID id);
}
