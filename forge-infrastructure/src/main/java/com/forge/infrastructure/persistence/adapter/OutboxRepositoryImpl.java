package com.forge.infrastructure.persistence.adapter;

import com.forge.core.domain.outbox.OutboxRecord;
import com.forge.core.port.repository.OutboxRepository;
import com.forge.infrastructure.persistence.entity.OutboxEntity;
import com.forge.infrastructure.persistence.jpa.OutboxJpaRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;

@Component
@RequiredArgsConstructor
public class OutboxRepositoryImpl implements OutboxRepository {

    private final OutboxJpaRepository jpaRepository;

    @Override
    public OutboxRecord save(OutboxRecord record) {
        OutboxEntity entity = OutboxEntity.builder()
                .jobId(record.getJobId())
                .topic(record.getTopic())
                .partitionKey(record.getPartitionKey())
                .payload(record.getPayload())
                .published(false)
                .publishAttemptCount(0)
                .createdAt(Instant.now())
                .build();
        OutboxEntity saved = jpaRepository.save(entity);
        return record.toBuilder().id(saved.getId()).build();
    }

    @Override
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public List<OutboxRecord> findUnpublishedBatch(int limit) {
        return jpaRepository.findUnpublishedBatch(limit).stream()
                .map(this::toDomain)
                .toList();
    }

    @Override
    @Transactional
    public void markPublished(Long outboxId) {
        jpaRepository.markPublished(outboxId, Instant.now());
    }

    @Override
    @Transactional
    public void incrementPublishAttempt(Long outboxId, String errorMessage) {
        jpaRepository.incrementPublishAttempt(outboxId, errorMessage);
    }

    @Override
    @Transactional
    public void deletePublishedBefore(Instant cutoff) {
        jpaRepository.deletePublishedBefore(cutoff);
    }

    private OutboxRecord toDomain(OutboxEntity e) {
        return OutboxRecord.builder()
                .id(e.getId())
                .jobId(e.getJobId())
                .topic(e.getTopic())
                .partitionKey(e.getPartitionKey())
                .payload(e.getPayload())
                .published(e.isPublished())
                .publishedAt(e.getPublishedAt())
                .publishAttemptCount(e.getPublishAttemptCount())
                .lastPublishError(e.getLastPublishError())
                .createdAt(e.getCreatedAt())
                .build();
    }
}
