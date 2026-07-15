package com.forge.infrastructure.persistence.jpa;

import com.forge.infrastructure.persistence.entity.OutboxEntity;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import java.time.Instant;
import java.util.List;

@Repository
public interface OutboxJpaRepository extends JpaRepository<OutboxEntity, Long> {

    @Query(value = """
            SELECT * FROM job_outbox
            WHERE published = false
            ORDER BY id ASC
            LIMIT :limit
            FOR UPDATE SKIP LOCKED
            """, nativeQuery = true)
    List<OutboxEntity> findUnpublishedBatch(@Param("limit") int limit);

    @Modifying
    @Query("""
            UPDATE OutboxEntity o SET o.published = true, o.publishedAt = :now
            WHERE o.id = :id
            """)
    void markPublished(@Param("id") Long id, @Param("now") Instant now);

    @Modifying
    @Query("""
            UPDATE OutboxEntity o
            SET o.publishAttemptCount = o.publishAttemptCount + 1,
                o.lastPublishError = :error
            WHERE o.id = :id
            """)
    void incrementPublishAttempt(@Param("id") Long id, @Param("error") String error);

    @Modifying
    @Query("DELETE FROM OutboxEntity o WHERE o.published = true AND o.publishedAt < :cutoff")
    void deletePublishedBefore(@Param("cutoff") Instant cutoff);
}
