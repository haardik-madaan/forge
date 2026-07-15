package com.forge.sdk;

import com.fasterxml.jackson.databind.JsonNode;
import org.slf4j.Logger;

import java.time.Instant;
import java.util.UUID;

/**
 * Execution context injected into every job handler invocation.
 *
 * <p>Provides the handler with:</p>
 * <ul>
 *   <li>Typed access to the job payload</li>
 *   <li>Job metadata (ID, type, attempt number)</li>
 *   <li>A structured logger pre-configured with job context</li>
 *   <li>Progress reporting</li>
 *   <li>Cancellation detection</li>
 * </ul>
 *
 * <p>Handlers should NOT use {@code System.out} or create their own Logger.
 * Use {@link #getLogger()} so all logs include job context fields.</p>
 */
public interface JobContext<P> {

    /** The unique ID of this job. */
    UUID getJobId();

    /** The logical job type (e.g. "AI_DOCUMENT_SUMMARY"). */
    String getJobType();

    /** The namespace of the team that submitted this job. */
    String getNamespace();

    /** 1-based attempt number. First execution = 1. */
    int getAttemptNumber();

    /** Maximum attempts configured for this job. */
    int getMaxAttempts();

    /**
     * The deserialized job payload. Generic type {@code P} is determined by
     * the {@link JobHandler} interface's type parameter.
     */
    P getPayload();

    /** Raw JSON payload, for access before deserialization. */
    JsonNode getRawPayload();

    /**
     * W3C Trace-Parent / correlation ID from the original submitter.
     * Use this to correlate Forge logs with the submitting service's trace.
     */
    String getCorrelationId();

    /** When the current attempt started. */
    Instant getStartedAt();

    /**
     * Structured logger pre-populated with job context fields (jobId, namespace, etc.).
     * Use this for all logging within the handler.
     */
    Logger getLogger();

    /**
     * Reports execution progress to the Forge control plane.
     * Progress is visible in the Forge dashboard and API.
     *
     * @param percent 0–100
     * @param message Human-readable status, e.g. "Processing page 5 of 20"
     */
    void reportProgress(int percent, String message);

    /**
     * Returns true if a cancellation request has been received for this job.
     * Handlers should check this periodically for long-running tasks and
     * throw {@link JobExecutionException} with {@code retryable = false} if cancelled.
     */
    boolean isCancellationRequested();
}
