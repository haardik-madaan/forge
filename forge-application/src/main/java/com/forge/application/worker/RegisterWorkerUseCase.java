package com.forge.application.worker;

import com.forge.core.domain.worker.Worker;
import com.forge.core.domain.worker.WorkerStatus;
import com.forge.core.port.repository.WorkerRepository;
import lombok.Builder;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.Set;

/**
 * Use case: register a new worker instance or update an existing one.
 *
 * <p>Called by the Forge SDK on worker startup. If a worker with the same ID
 * already exists (e.g. after a pod restart), its record is updated in place.</p>
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class RegisterWorkerUseCase {

    private final WorkerRepository workerRepository;

    @Transactional
    public Worker execute(Command command) {
        Worker existing = workerRepository.findById(command.workerId()).orElse(null);

        Worker worker;
        if (existing != null) {
            // Re-registration after pod restart — reset to ONLINE
            worker = existing.toBuilder()
                    .status(WorkerStatus.ONLINE)
                    .host(command.host())
                    .port(command.port())
                    .handledJobTypes(command.handledJobTypes())
                    .sdkVersion(command.sdkVersion())
                    .lastHeartbeatAt(Instant.now())
                    .deregisteredAt(null)
                    .build();
        } else {
            worker = Worker.builder()
                    .id(command.workerId())
                    .namespace(command.namespace())
                    .workerPool(command.workerPool())
                    .host(command.host())
                    .port(command.port())
                    .status(WorkerStatus.ONLINE)
                    .handledJobTypes(command.handledJobTypes())
                    .sdkVersion(command.sdkVersion())
                    .activeJobCount(0)
                    .registeredAt(Instant.now())
                    .lastHeartbeatAt(Instant.now())
                    .build();
        }

        Worker saved = workerRepository.save(worker);
        log.info("Worker registered: id={} pool={} namespace={} handles={}",
                saved.getId(), saved.getWorkerPool(), saved.getNamespace(), saved.getHandledJobTypes());
        return saved;
    }

    @Builder
    public record Command(
            String workerId,
            String namespace,
            String workerPool,
            String host,
            int port,
            Set<String> handledJobTypes,
            String sdkVersion
    ) {}
}
