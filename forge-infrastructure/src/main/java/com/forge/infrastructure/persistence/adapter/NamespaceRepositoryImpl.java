package com.forge.infrastructure.persistence.adapter;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.forge.core.domain.namespace.Namespace;
import com.forge.core.domain.namespace.Quota;
import com.forge.core.domain.job.RetryPolicy;
import com.forge.core.port.repository.NamespaceRepository;
import com.forge.infrastructure.persistence.entity.NamespaceEntity;
import com.forge.infrastructure.persistence.jpa.NamespaceJpaRepository;
import lombok.RequiredArgsConstructor;
import lombok.SneakyThrows;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;

/**
 * Adapter implementing the {@link NamespaceRepository} port using Spring Data JPA.
 */
@Component
@RequiredArgsConstructor
public class NamespaceRepositoryImpl implements NamespaceRepository {

    private final NamespaceJpaRepository jpaRepository;
    private final ObjectMapper objectMapper;

    @Override
    public Namespace save(Namespace namespace) {
        NamespaceEntity entity = toEntity(namespace);
        NamespaceEntity saved = jpaRepository.save(entity);
        return toDomain(saved);
    }

    @Override
    public Optional<Namespace> findById(String id) {
        return jpaRepository.findById(id).map(this::toDomain);
    }

    @Override
    public List<Namespace> findAll() {
        return jpaRepository.findAll().stream().map(this::toDomain).toList();
    }

    @Override
    public boolean existsById(String id) {
        return jpaRepository.existsById(id);
    }

    private NamespaceEntity toEntity(Namespace ns) {
        if (ns == null) return null;
        return NamespaceEntity.builder()
                .id(ns.getId())
                .displayName(ns.getDisplayName())
                .ownerTeam(ns.getOwnerTeam())
                .contactEmail(ns.getContactEmail())
                .status(ns.getStatus() != null ? ns.getStatus().name() : null)
                .quotaMaxJobsPerMin(ns.getQuota() != null ? ns.getQuota().getMaxJobsPerMinute() : 0)
                .quotaMaxConcurrent(ns.getQuota() != null ? ns.getQuota().getMaxConcurrentJobs() : 0)
                .quotaMaxPayloadBytes(ns.getQuota() != null ? ns.getQuota().getMaxPayloadSizeBytes() : 0)
                .quotaMaxRetentionDays(ns.getQuota() != null ? ns.getQuota().getMaxRetentionDays() : 0)
                .quotaMaxWorkerPools(ns.getQuota() != null ? ns.getQuota().getMaxWorkerPools() : 0)
                .quotaDlqAlertThreshold(ns.getQuota() != null ? ns.getQuota().getDlqAlertThreshold() : 0)
                .defaultRetryPolicy(serializeRetryPolicy(ns.getDefaultRetryPolicy()))
                .allowedJobTypes(ns.getAllowedJobTypes() != null ? new ArrayList<>(ns.getAllowedJobTypes()) : List.of())
                .criticalPriorityEnabled(ns.isCriticalPriorityEnabled())
                .createdAt(ns.getCreatedAt())
                .updatedAt(ns.getUpdatedAt())
                .build();
    }

    private Namespace toDomain(NamespaceEntity e) {
        if (e == null) return null;
        return Namespace.builder()
                .id(e.getId())
                .displayName(e.getDisplayName())
                .ownerTeam(e.getOwnerTeam())
                .contactEmail(e.getContactEmail())
                .status(e.getStatus() != null ? Namespace.NamespaceStatus.valueOf(e.getStatus()) : null)
                .quota(Quota.builder()
                        .maxJobsPerMinute(e.getQuotaMaxJobsPerMin())
                        .maxConcurrentJobs(e.getQuotaMaxConcurrent())
                        .maxPayloadSizeBytes(e.getQuotaMaxPayloadBytes())
                        .maxRetentionDays(e.getQuotaMaxRetentionDays())
                        .maxWorkerPools(e.getQuotaMaxWorkerPools())
                        .dlqAlertThreshold(e.getQuotaDlqAlertThreshold())
                        .build())
                .defaultRetryPolicy(deserializeRetryPolicy(e.getDefaultRetryPolicy()))
                .allowedJobTypes(e.getAllowedJobTypes() != null ? new HashSet<>(e.getAllowedJobTypes()) : new HashSet<>())
                .criticalPriorityEnabled(e.isCriticalPriorityEnabled())
                .createdAt(e.getCreatedAt())
                .updatedAt(e.getUpdatedAt())
                .build();
    }

    @SneakyThrows
    private JsonNode serializeRetryPolicy(RetryPolicy policy) {
        if (policy == null) return null;
        return objectMapper.valueToTree(policy);
    }

    @SneakyThrows
    private RetryPolicy deserializeRetryPolicy(JsonNode node) {
        if (node == null) return RetryPolicy.DEFAULT;
        return objectMapper.treeToValue(node, RetryPolicy.class);
    }
}
