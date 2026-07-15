package com.forge.core.port.repository;

import com.forge.core.domain.outbox.OutboxRecord;

import java.time.Instant;
import java.util.List;

/**
 * Repository port for the transactional outbox.
 *
 * <p>Critical invariant: {@link #save(OutboxRecord)} must always be called within the
 * same transaction as {@link JobRepository#save(com.forge.core.domain.job.Job)}.
 * Violating this breaks the outbox pattern guarantee.</p>
 */
public interface OutboxRepository {

    OutboxRecord save(OutboxRecord record);

    /**
     * Fetches a batch of unpublished outbox records in FIFO order.
     * Uses SELECT ... FOR UPDATE SKIP LOCKED for concurrent-safe parallel relay processing.
     */
    List<OutboxRecord> findUnpublishedBatch(int limit);

    void markPublished(Long outboxId);

    void incrementPublishAttempt(Long outboxId, String errorMessage);

    /** Cleanup: delete published records older than the given cutoff. */
    void deletePublishedBefore(Instant cutoff);
}
