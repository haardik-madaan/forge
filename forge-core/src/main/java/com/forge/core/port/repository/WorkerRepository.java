package com.forge.core.port.repository;

import com.forge.core.domain.worker.Worker;
import com.forge.core.domain.worker.WorkerStatus;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

/**
 * Repository port for the {@link Worker} entity.
 */
public interface WorkerRepository {

    Worker save(Worker worker);

    Optional<Worker> findById(String id);

    List<Worker> findByNamespace(String namespace);

    List<Worker> findByNamespaceAndStatus(String namespace, WorkerStatus status);

    /**
     * Finds online workers whose last heartbeat is before the cutoff time.
     * Used by the Heartbeat Monitor to detect stale workers.
     */
    List<Worker> findOnlineWorkersWithHeartbeatBefore(Instant cutoff);

    int countByNamespaceAndStatus(String namespace, WorkerStatus status);
}
