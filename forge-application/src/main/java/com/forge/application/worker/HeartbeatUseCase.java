package com.forge.application.worker;

import com.forge.core.domain.worker.Worker;
import com.forge.core.port.repository.WorkerRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.UUID;

/**
 * Use case: record a heartbeat from a live worker.
 *
 * <p>Updates the worker's {@code lastHeartbeatAt} and {@code activeJobCount}.
 * If the worker was previously OFFLINE or DEGRADED, it is promoted back to ONLINE.</p>
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class HeartbeatUseCase {

    private final WorkerRepository workerRepository;

    @Transactional
    public void execute(String workerId, int activeJobCount, List<UUID> activeJobIds) {
        Worker worker = workerRepository.findById(workerId).orElse(null);

        if (worker == null) {
            log.warn("Received heartbeat from unregistered worker: {}. Ignoring.", workerId);
            return;
        }

        worker.recordHeartbeat(activeJobCount);
        workerRepository.save(worker);

        log.debug("Heartbeat recorded: workerId={} activeJobs={}", workerId, activeJobCount);
    }
}
