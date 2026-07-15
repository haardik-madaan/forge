package com.forge.core.port.messaging;

import com.forge.core.domain.job.Job;

/**
 * Output port for publishing job lifecycle events.
 *
 * <p>Events are published to {@code forge.events.job-lifecycle} Kafka topic and are
 * used for dashboard updates, external team integrations, and audit purposes.</p>
 */
public interface JobEventPublisher {

    void publishJobSubmitted(Job job);

    void publishJobQueued(Job job);

    void publishJobStarted(Job job);

    void publishJobCompleted(Job job);

    void publishJobFailed(Job job, String errorMessage, String errorClass);

    void publishJobRetryScheduled(Job job);

    void publishJobDead(Job job, String reason);

    void publishJobCancelled(Job job, String reason);

    void publishJobExpired(Job job);

    void publishJobTimedOut(Job job, String workerId);
}
