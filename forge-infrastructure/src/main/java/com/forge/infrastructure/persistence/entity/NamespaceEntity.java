package com.forge.infrastructure.persistence.entity;

import com.fasterxml.jackson.databind.JsonNode;
import jakarta.persistence.*;
import lombok.*;
import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;

import java.time.Instant;
import java.util.List;

@Entity
@Table(name = "namespaces")
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class NamespaceEntity {

    @Id
    @Column(name = "id", nullable = false, updatable = false)
    private String id;

    @Column(name = "display_name", nullable = false)
    private String displayName;

    @Column(name = "owner_team", nullable = false)
    private String ownerTeam;

    @Column(name = "contact_email", nullable = false)
    private String contactEmail;

    @Column(name = "status", nullable = false)
    private String status;

    // Quota
    @Column(name = "quota_max_jobs_per_min", nullable = false)
    private int quotaMaxJobsPerMin;

    @Column(name = "quota_max_concurrent", nullable = false)
    private int quotaMaxConcurrent;

    @Column(name = "quota_max_payload_bytes", nullable = false)
    private int quotaMaxPayloadBytes;

    @Column(name = "quota_max_retention_days", nullable = false)
    private int quotaMaxRetentionDays;

    @Column(name = "quota_max_worker_pools", nullable = false)
    private int quotaMaxWorkerPools;

    @Column(name = "quota_dlq_alert_threshold", nullable = false)
    private int quotaDlqAlertThreshold;

    @JdbcTypeCode(SqlTypes.JSON)
    @Column(name = "default_retry_policy", nullable = false, columnDefinition = "jsonb")
    private JsonNode defaultRetryPolicy;

    @Column(name = "allowed_job_types", columnDefinition = "TEXT[]")
    private List<String> allowedJobTypes;

    @Column(name = "critical_priority_enabled", nullable = false)
    private boolean criticalPriorityEnabled;

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    @PrePersist
    void prePersist() {
        if (createdAt == null) createdAt = Instant.now();
        updatedAt = Instant.now();
    }

    @PreUpdate
    void preUpdate() {
        updatedAt = Instant.now();
    }
}
