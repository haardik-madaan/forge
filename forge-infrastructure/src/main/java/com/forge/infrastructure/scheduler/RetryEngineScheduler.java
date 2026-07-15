package com.forge.infrastructure.scheduler;

import com.forge.application.job.RetryClassifier;
import com.forge.core.domain.job.Job;
import com.forge.core.domain.job.JobStatus;
import com.forge.core.domain.outbox.OutboxRecord;
import com.forge.core.port.repository.JobRepository;
import com.forge.core.port.repository.OutboxRepository;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;

/**
 * Retry Engine — polls for RETRYING/TIMED_OUT/FAILED jobs ready to be re-dispatched.
 *
 * <p>When a job's {@code next_attempt_at} has elapsed, this engine re-queues it by
 * creating a new Outbox record. The Outbox Relay then publishes it to Kafka.</p>
 *
 * <p>Uses SELECT ... FOR UPDATE SKIP LOCKED so multiple engine instances running
 * concurrently in different pods never process the same job twice.</p>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class RetryEngineScheduler {

    private static final int BATCH_SIZE = 50;

    private final JobRepository jobRepository;
    private final OutboxRepository outboxRepository;
    private final MeterRegistry meterRegistry;

    @Scheduled(fixedDelay = 5_000)
    @Transactional
    public void processRetries() {
        List<Job> dueJobs = jobRepository.findDueRetryJobs(Instant.now(), BATCH_SIZE);

        if (dueJobs.isEmpty()) {
            return;
        }

        log.debug("Retry Engine processing {} due jobs", dueJobs.size());

        for (Job job : dueJobs) {
            requeue(job);
        }
    }

    private void requeue(Job job) {
        try {
            // Transition to QUEUED
            job.markQueued();
            jobRepository.save(job);

            // Create new outbox record to publish to Kafka
            OutboxRecord outbox = OutboxRecord.builder()
                    .jobId(job.getId())
                    .topic(job.getPriority().getTopicName())
                    .partitionKey(job.getNamespace() + ":" + job.getType())
                    .payload(job.getPayload())
                    .published(false)
                    .publishAttemptCount(0)
                    .createdAt(Instant.now())
                    .build();
            outboxRepository.save(outbox);

            meterRegistry.counter("forge.job.retry",
                    "namespace", job.getNamespace(),
                    "job_type", job.getType(),
                    "attempt", String.valueOf(job.getAttemptCount())).increment();

            log.info("Job {} re-queued for retry attempt {} (type={})",
                    job.getId(), job.getAttemptCount() + 1, job.getType());

        } catch (Exception e) {
            log.error("Failed to requeue job {}: {}", job.getId(), e.getMessage(), e);
        }
    }
}
