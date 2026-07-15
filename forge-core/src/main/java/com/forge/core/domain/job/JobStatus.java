package com.forge.core.domain.job;

/**
 * Canonical lifecycle states for a Job in Forge.
 *
 * <p>Terminal states (COMPLETED, DEAD, CANCELLED, EXPIRED) are immutable — once a job
 * reaches a terminal state it can never be transitioned to another state.</p>
 *
 * <p>Transition rules are enforced by {@link com.forge.application.job.JobStateMachine}.</p>
 */
public enum JobStatus {

    /**
     * Job has been submitted and persisted. Outbox record created.
     * Waiting for Outbox Relay to publish to Kafka.
     */
    PENDING(false),

    /**
     * Job has a future {@code scheduledAt} time and is not yet eligible for dispatch.
     * Scheduler Service transitions this to PENDING when the time arrives.
     */
    SCHEDULED(false),

    /**
     * Published to Kafka. Waiting for a worker to pick it up.
     */
    QUEUED(false),

    /**
     * A worker has acquired the Redis lease and is actively executing the handler.
     */
    RUNNING(false),

    /**
     * Handler returned successfully. Terminal state.
     */
    COMPLETED(true),

    /**
     * Handler threw an exception on the current attempt.
     * May transition to RETRYING (if retryable + attempts remaining) or DEAD.
     */
    FAILED(false),

    /**
     * Retry Engine has scheduled the next attempt.
     * Will return to QUEUED after the backoff delay elapses.
     */
    RETRYING(false),

    /**
     * Worker heartbeat stopped while the job was RUNNING.
     * Heartbeat Monitor transitions to this; Retry Engine then re-evaluates.
     */
    TIMED_OUT(false),

    /**
     * All retry attempts exhausted. Job moved to DLQ Kafka topic. Terminal state.
     */
    DEAD(true),

    /**
     * Explicitly cancelled via API before completion. Terminal state.
     */
    CANCELLED(true),

    /**
     * Execution suspended by an operator. Will resume on explicit command.
     */
    PAUSED(false),

    /**
     * TTL exceeded before the job could be completed. Terminal state.
     */
    EXPIRED(true);

    private final boolean terminal;

    JobStatus(boolean terminal) {
        this.terminal = terminal;
    }

    public boolean isTerminal() {
        return terminal;
    }

    public boolean isActive() {
        return this == RUNNING || this == QUEUED;
    }

    public boolean isWaiting() {
        return this == PENDING || this == SCHEDULED || this == RETRYING || this == PAUSED;
    }
}
