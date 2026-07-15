package com.forge.application.job;

import com.forge.core.domain.job.Job;
import com.forge.core.domain.job.JobStatus;
import com.forge.core.exception.IllegalJobStateTransitionException;
import org.springframework.stereotype.Component;

import java.util.EnumMap;
import java.util.EnumSet;
import java.util.Map;
import java.util.Set;

/**
 * Enforces the formal state machine for {@link Job} lifecycle transitions.
 *
 * <p>All state changes MUST flow through this class. Direct status field
 * mutation (e.g. {@code job.setStatus(RUNNING)}) is prohibited.</p>
 *
 * <p>The transition table defines which transitions are legal. Any attempt
 * to make an illegal transition throws {@link IllegalJobStateTransitionException}.</p>
 */
@Component
public class JobStateMachine {

    /**
     * Defines every legal (fromState → allowedTargetStates) transition.
     * Terminal states map to an empty set — no transitions are permitted from them.
     */
    private static final Map<JobStatus, Set<JobStatus>> LEGAL_TRANSITIONS;

    static {
        LEGAL_TRANSITIONS = new EnumMap<>(JobStatus.class);

        LEGAL_TRANSITIONS.put(JobStatus.PENDING,    EnumSet.of(
                JobStatus.QUEUED, JobStatus.CANCELLED, JobStatus.EXPIRED));

        LEGAL_TRANSITIONS.put(JobStatus.SCHEDULED,  EnumSet.of(
                JobStatus.PENDING, JobStatus.CANCELLED, JobStatus.EXPIRED));

        LEGAL_TRANSITIONS.put(JobStatus.QUEUED,     EnumSet.of(
                JobStatus.RUNNING, JobStatus.CANCELLED, JobStatus.PAUSED, JobStatus.EXPIRED));

        LEGAL_TRANSITIONS.put(JobStatus.RUNNING,    EnumSet.of(
                JobStatus.COMPLETED, JobStatus.FAILED, JobStatus.TIMED_OUT, JobStatus.CANCELLED));

        LEGAL_TRANSITIONS.put(JobStatus.FAILED,     EnumSet.of(
                JobStatus.RETRYING, JobStatus.DEAD, JobStatus.CANCELLED));

        LEGAL_TRANSITIONS.put(JobStatus.TIMED_OUT,  EnumSet.of(
                JobStatus.RETRYING, JobStatus.DEAD, JobStatus.CANCELLED));

        LEGAL_TRANSITIONS.put(JobStatus.RETRYING,   EnumSet.of(
                JobStatus.QUEUED, JobStatus.CANCELLED, JobStatus.EXPIRED));

        LEGAL_TRANSITIONS.put(JobStatus.PAUSED,     EnumSet.of(
                JobStatus.QUEUED, JobStatus.CANCELLED));

        // Terminal states — no outgoing transitions
        LEGAL_TRANSITIONS.put(JobStatus.COMPLETED,  EnumSet.noneOf(JobStatus.class));
        LEGAL_TRANSITIONS.put(JobStatus.DEAD,       EnumSet.noneOf(JobStatus.class));
        LEGAL_TRANSITIONS.put(JobStatus.CANCELLED,  EnumSet.noneOf(JobStatus.class));
        LEGAL_TRANSITIONS.put(JobStatus.EXPIRED,    EnumSet.noneOf(JobStatus.class));
    }

    /**
     * Validates and applies a state transition to the given job.
     *
     * @param job    the job to transition
     * @param target the desired target state
     * @throws IllegalJobStateTransitionException if the transition is not permitted
     */
    public void transition(Job job, JobStatus target) {
        Set<JobStatus> allowed = LEGAL_TRANSITIONS.getOrDefault(job.getStatus(), EnumSet.noneOf(JobStatus.class));

        if (!allowed.contains(target)) {
            throw new IllegalJobStateTransitionException(job.getId(), job.getStatus(), target);
        }

        applyTransition(job, target);
    }

    private void applyTransition(Job job, JobStatus target) {
        switch (target) {
            case PENDING    -> job.markPending();
            case QUEUED     -> job.markQueued();
            case COMPLETED  -> job.markCompleted();
            case FAILED     -> job.markFailed();
            case TIMED_OUT  -> job.markTimedOut();
            case DEAD       -> job.markDead();
            case CANCELLED  -> job.markCancelled();
            case PAUSED     -> job.markPaused();
            case EXPIRED    -> job.markExpired();
            default -> throw new IllegalArgumentException("Unhandled target state: " + target);
        }
    }

    /**
     * Returns true if the given transition is permitted, without throwing.
     */
    public boolean isTransitionAllowed(JobStatus from, JobStatus to) {
        return LEGAL_TRANSITIONS.getOrDefault(from, EnumSet.noneOf(JobStatus.class)).contains(to);
    }
}
