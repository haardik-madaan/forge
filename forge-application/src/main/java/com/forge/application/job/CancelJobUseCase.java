package com.forge.application.job;

import com.forge.core.domain.job.Job;
import com.forge.core.domain.job.JobStatus;
import com.forge.core.exception.JobNotFoundException;
import com.forge.core.port.messaging.JobEventPublisher;
import com.forge.core.port.repository.JobRepository;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.UUID;

/**
 * Use case: cancel a job that has not yet reached a terminal state.
 *
 * <p>If the job is QUEUED or PENDING, it is immediately transitioned to CANCELLED.
 * If the job is RUNNING, a cancellation signal is persisted and the worker is expected
 * to detect it via {@code JobContext.isCancellationRequested()}.</p>
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class CancelJobUseCase {

    private final JobRepository jobRepository;
    private final JobStateMachine stateMachine;
    private final JobEventPublisher eventPublisher;
    private final MeterRegistry meterRegistry;

    @Transactional
    public void execute(UUID jobId, String reason, String cancelledBy) {
        Job job = jobRepository.findById(jobId)
                .orElseThrow(() -> new JobNotFoundException(jobId));

        if (job.getStatus().isTerminal()) {
            throw new IllegalStateException(
                    "Cannot cancel job %s — already in terminal state %s"
                            .formatted(jobId, job.getStatus()));
        }

        stateMachine.transition(job, JobStatus.CANCELLED);
        jobRepository.save(job);

        eventPublisher.publishJobCancelled(job, reason);

        meterRegistry.counter("forge.job.cancelled",
                "namespace", job.getNamespace(),
                "job_type", job.getType(),
                "cancelled_by", cancelledBy != null ? cancelledBy : "api").increment();

        log.info("Job cancelled: id={} reason='{}' by='{}'", jobId, reason, cancelledBy);
    }
}
