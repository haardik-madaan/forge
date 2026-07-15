package com.forge.core.domain.job;

import lombok.Builder;
import lombok.Value;

import java.time.Instant;

/**
 * Immutable snapshot of a job's execution progress at a given moment.
 * Reported by the handler via {@code JobContext.reportProgress()}.
 */
@Value
@Builder
public class JobProgress {

    /** Progress percentage: 0–100. */
    int percent;

    /** Human-readable status message, e.g. "Fetching document". */
    String message;

    Instant reportedAt;
}
