package com.forge.core.domain.job;

import lombok.Builder;
import lombok.Value;

import java.time.Instant;
import java.util.UUID;

/**
 * Captures the details of a single execution attempt of a {@link Job}.
 *
 * <p>One job may have many attempts. Each attempt is immutable once terminal.
 * This provides a full audit trail of every execution, including worker identity,
 * timing, and error details.</p>
 */
@Value
@Builder(toBuilder = true)
public class JobAttempt {

    UUID id;
    UUID jobId;

    /** 1-based attempt number (first execution = 1). */
    int attemptNumber;

    String workerId;
    String workerHost;

    AttemptStatus status;

    Instant startedAt;
    Instant completedAt;

    /** Wall-clock execution duration in milliseconds. Null if not yet complete. */
    Long durationMs;

    /** Exception message from the handler. Null on success. */
    String errorMessage;

    /** Fully-qualified class name of the exception. Null on success. */
    String errorClass;

    /** Full stack trace. Truncated to 10,000 characters if longer. */
    String errorStackTrace;

    /** Last progress snapshot (0–100) reported before terminal state. */
    Integer progressPercent;
    String progressMessage;

    // ─── Status Enum ─────────────────────────────────────────────────────────

    enum AttemptStatus {
        RUNNING,
        COMPLETED,
        FAILED,
        TIMED_OUT,
        CANCELLED
    }
}
