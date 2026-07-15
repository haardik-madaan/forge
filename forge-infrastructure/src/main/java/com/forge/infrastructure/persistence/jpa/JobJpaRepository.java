package com.forge.infrastructure.persistence.jpa;

import com.forge.infrastructure.persistence.entity.JobEntity;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * Spring Data JPA repository for {@link JobEntity}.
 *
 * <p>Native SQL is used for performance-critical queries. SKIP LOCKED is used
 * on any query where multiple service instances may compete for the same rows
 * (Retry Engine, Outbox Relay, Scheduler).</p>
 */
@Repository
public interface JobJpaRepository extends JpaRepository<JobEntity, UUID> {

    Optional<JobEntity> findByNamespaceIdAndIdempotencyKey(String namespaceId, String idempotencyKey);

    List<JobEntity> findByNamespaceIdAndStatusIn(String namespaceId, List<String> statuses);

    @Query(value = """
            SELECT * FROM jobs
            WHERE status IN ('RETRYING', 'FAILED', 'TIMED_OUT')
              AND next_attempt_at <= :asOf
            ORDER BY next_attempt_at ASC
            LIMIT :limit
            FOR UPDATE SKIP LOCKED
            """, nativeQuery = true)
    List<JobEntity> findDueRetryJobs(@Param("asOf") Instant asOf, @Param("limit") int limit);

    @Query(value = """
            SELECT * FROM jobs
            WHERE status = 'SCHEDULED'
              AND scheduled_at <= :asOf
            ORDER BY scheduled_at ASC
            LIMIT :limit
            FOR UPDATE SKIP LOCKED
            """, nativeQuery = true)
    List<JobEntity> findDueScheduledJobs(@Param("asOf") Instant asOf, @Param("limit") int limit);

    List<JobEntity> findByCurrentWorkerIdAndStatus(String workerId, String status);

    @Query(value = """
            SELECT * FROM jobs
            WHERE expires_at <= :asOf
              AND status NOT IN ('COMPLETED', 'DEAD', 'CANCELLED', 'EXPIRED')
            ORDER BY expires_at ASC
            LIMIT :limit
            """, nativeQuery = true)
    List<JobEntity> findExpiredJobs(@Param("asOf") Instant asOf, @Param("limit") int limit);

    @Query(value = """
            SELECT COUNT(*) FROM jobs
            WHERE namespace_id = :namespace
              AND status IN ('QUEUED', 'RUNNING')
            """, nativeQuery = true)
    int countActiveByNamespace(@Param("namespace") String namespace);
}
