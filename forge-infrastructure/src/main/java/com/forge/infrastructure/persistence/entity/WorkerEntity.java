package com.forge.infrastructure.persistence.entity;

import jakarta.persistence.*;
import lombok.*;

import java.time.Instant;
import java.util.List;

@Entity
@Table(name = "workers")
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class WorkerEntity {

    @Id
    @Column(name = "id", nullable = false)
    private String id;

    @Column(name = "namespace_id", nullable = false)
    private String namespaceId;

    @Column(name = "worker_pool", nullable = false)
    private String workerPool;

    @Column(name = "host", nullable = false)
    private String host;

    @Column(name = "port", nullable = false)
    private int port;

    @Column(name = "status", nullable = false)
    private String status;

    @Column(name = "handled_job_types", columnDefinition = "TEXT[]")
    private List<String> handledJobTypes;

    @Column(name = "sdk_version")
    private String sdkVersion;

    @Column(name = "active_job_count", nullable = false)
    private int activeJobCount;

    @Column(name = "registered_at", nullable = false, updatable = false)
    private Instant registeredAt;

    @Column(name = "last_heartbeat_at", nullable = false)
    private Instant lastHeartbeatAt;

    @Column(name = "deregistered_at")
    private Instant deregisteredAt;

    @PrePersist
    void prePersist() {
        if (registeredAt == null) registeredAt = Instant.now();
        if (lastHeartbeatAt == null) lastHeartbeatAt = Instant.now();
    }
}
