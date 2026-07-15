package com.forge.infrastructure.persistence.adapter;

import com.forge.core.domain.worker.Worker;
import com.forge.core.domain.worker.WorkerStatus;
import com.forge.core.port.repository.WorkerRepository;
import com.forge.infrastructure.persistence.entity.WorkerEntity;
import com.forge.infrastructure.persistence.jpa.WorkerJpaRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;

/**
 * Adapter implementing the {@link WorkerRepository} port using Spring Data JPA.
 */
@Component
@RequiredArgsConstructor
public class WorkerRepositoryImpl implements WorkerRepository {

    private final WorkerJpaRepository jpaRepository;

    @Override
    public Worker save(Worker worker) {
        WorkerEntity entity = toEntity(worker);
        WorkerEntity saved = jpaRepository.save(entity);
        return toDomain(saved);
    }

    @Override
    public Optional<Worker> findById(String id) {
        return jpaRepository.findById(id).map(this::toDomain);
    }

    @Override
    public List<Worker> findByNamespace(String namespace) {
        return jpaRepository.findByNamespaceId(namespace).stream()
                .map(this::toDomain)
                .toList();
    }

    @Override
    public List<Worker> findByNamespaceAndStatus(String namespace, WorkerStatus status) {
        return jpaRepository.findByNamespaceIdAndStatus(namespace, status.name()).stream()
                .map(this::toDomain)
                .toList();
    }

    @Override
    public List<Worker> findOnlineWorkersWithHeartbeatBefore(Instant cutoff) {
        return jpaRepository.findOnlineWorkersWithHeartbeatBefore(cutoff).stream()
                .map(this::toDomain)
                .toList();
    }

    @Override
    public int countByNamespaceAndStatus(String namespace, WorkerStatus status) {
        return jpaRepository.countByNamespaceIdAndStatus(namespace, status.name());
    }

    private WorkerEntity toEntity(Worker w) {
        if (w == null) return null;
        return WorkerEntity.builder()
                .id(w.getId())
                .namespaceId(w.getNamespace())
                .workerPool(w.getWorkerPool())
                .host(w.getHost())
                .port(w.getPort())
                .status(w.getStatus() != null ? w.getStatus().name() : null)
                .handledJobTypes(w.getHandledJobTypes() != null ? new ArrayList<>(w.getHandledJobTypes()) : List.of())
                .sdkVersion(w.getSdkVersion())
                .activeJobCount(w.getActiveJobCount())
                .registeredAt(w.getRegisteredAt())
                .lastHeartbeatAt(w.getLastHeartbeatAt())
                .deregisteredAt(w.getDeregisteredAt())
                .build();
    }

    private Worker toDomain(WorkerEntity e) {
        if (e == null) return null;
        return Worker.builder()
                .id(e.getId())
                .namespace(e.getNamespaceId())
                .workerPool(e.getWorkerPool())
                .host(e.getHost())
                .port(e.getPort())
                .status(e.getStatus() != null ? WorkerStatus.valueOf(e.getStatus()) : null)
                .handledJobTypes(e.getHandledJobTypes() != null ? new HashSet<>(e.getHandledJobTypes()) : new HashSet<>())
                .sdkVersion(e.getSdkVersion())
                .activeJobCount(e.getActiveJobCount())
                .registeredAt(e.getRegisteredAt())
                .lastHeartbeatAt(e.getLastHeartbeatAt())
                .deregisteredAt(e.getDeregisteredAt())
                .build();
    }
}
