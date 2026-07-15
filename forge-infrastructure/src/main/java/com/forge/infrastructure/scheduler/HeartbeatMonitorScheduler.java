package com.forge.infrastructure.scheduler;

import com.forge.application.job.RetryClassifier;
import com.forge.core.domain.job.Job;
import com.forge.core.domain.job.JobStatus;
import com.forge.core.port.repository.JobRepository;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;

/**
 * Heartbeat Monitor — detects dead workers and reclaims their orphaned jobs.
 *
 * <p>Scans for workers whose {@code last_heartbeat_at} has not been updated within
 * the configurable timeout window. For each stale worker, finds all RUNNING jobs
 * and transitions them to TIMED_OUT so the Retry Engine can re-evaluate them.</p>
 *
 * <p>This runs every 10 seconds. Detection latency = up to heartbeat_interval + scan_interval.</p>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class HeartbeatMonitorScheduler {

    private final JobRepository jobRepository;
    private final com.forge.core.port.repository.WorkerRepository workerRepository;
    private final com.forge.core.port.cache.LeaseStore leaseStore;
    private final MeterRegistry meterRegistry;

    private static final int HEARTBEAT_TIMEOUT_SECONDS = 90;

    @Scheduled(fixedDelay = 10_000)
    @Transactional
    public void detectStaleWorkers() {
        Instant cutoff = Instant.now().minusSeconds(HEARTBEAT_TIMEOUT_SECONDS);

        List<com.forge.core.domain.worker.Worker> staleWorkers =
                workerRepository.findOnlineWorkersWithHeartbeatBefore(cutoff);

        if (staleWorkers.isEmpty()) {
            return;
        }

        log.warn("Heartbeat Monitor detected {} stale workers", staleWorkers.size());

        for (com.forge.core.domain.worker.Worker staleWorker : staleWorkers) {
            reclaimWorkerJobs(staleWorker);
            staleWorker.markOffline();
            workerRepository.save(staleWorker);
        }
    }

    private void reclaimWorkerJobs(com.forge.core.domain.worker.Worker worker) {
        List<Job> orphanedJobs = jobRepository.findRunningJobsByWorkerId(worker.getId());

        if (orphanedJobs.isEmpty()) {
            log.info("Stale worker {} had no running jobs to reclaim", worker.getId());
            return;
        }

        log.warn("Reclaiming {} orphaned jobs from dead worker={}", orphanedJobs.size(), worker.getId());

        for (Job job : orphanedJobs) {
            job.markTimedOut();
            jobRepository.save(job);

            // Force release Redis lease so the Retry Engine can re-dispatch
            leaseStore.forceReleaseLease(job.getId());

            meterRegistry.counter("forge.job.timed_out",
                    "namespace", job.getNamespace(),
                    "job_type", job.getType()).increment();

            log.info("Job {} transitioned to TIMED_OUT after worker {} died",
                    job.getId(), worker.getId());
        }
    }
}
