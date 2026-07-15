package com.forge.core.exception;

import com.forge.core.domain.job.JobStatus;
import java.util.UUID;

/** Thrown when a requested job state transition is not permitted by the state machine. */
public class IllegalJobStateTransitionException extends RuntimeException {

    private final UUID jobId;
    private final JobStatus from;
    private final JobStatus to;

    public IllegalJobStateTransitionException(UUID jobId, JobStatus from, JobStatus to) {
        super("Cannot transition job %s from %s to %s".formatted(jobId, from, to));
        this.jobId = jobId;
        this.from = from;
        this.to = to;
    }

    public UUID getJobId()    { return jobId; }
    public JobStatus getFrom() { return from; }
    public JobStatus getTo()   { return to; }
}
