package com.forge.core.domain.job;

import lombok.Builder;
import lombok.Value;

import java.time.Duration;
import java.util.Set;

/**
 * Immutable value object defining the retry behaviour for a job.
 *
 * <p>Backoff formula (before jitter):</p>
 * <pre>
 *     delay = min(initialDelay × (backoffMultiplier ^ attemptNumber), maxDelay)
 * </pre>
 *
 * <p>With jitter (when {@code jitterEnabled = true}):</p>
 * <pre>
 *     jitter  = delay × jitterFactor × random(-1, 1)
 *     actual  = max(0, delay + jitter)
 * </pre>
 *
 * <p>Example with default settings (attempts 1–5):</p>
 * <pre>
 *   Attempt 1: ~30s
 *   Attempt 2: ~60s
 *   Attempt 3: ~120s (2 min)
 *   Attempt 4: ~240s (4 min)
 *   Attempt 5: max capped
 * </pre>
 */
@Value
@Builder(toBuilder = true)
public class RetryPolicy {

    /** Maximum number of execution attempts (inclusive of the first attempt). */
    int maxAttempts;

    /** Base delay before the first retry. */
    Duration initialDelay;

    /** Exponential multiplier applied to delay on each subsequent attempt. */
    double backoffMultiplier;

    /** Upper bound on computed delay to prevent unbounded wait times. */
    Duration maxDelay;

    /** Whether random jitter is applied to avoid retry storms. */
    boolean jitterEnabled;

    /**
     * Fraction of the computed delay added as jitter.
     * E.g. 0.25 means ±25% of the computed delay.
     */
    double jitterFactor;

    /**
     * Whitelist of fully-qualified exception class names that should trigger a retry.
     * When empty, ALL exceptions are retried (unless the handler marks them non-retryable).
     */
    Set<String> retryOn;

    /**
     * Blacklist of fully-qualified exception class names that should NEVER be retried,
     * regardless of the handler's retryable flag.
     */
    Set<String> noRetryOn;

    /** Platform default — used when no namespace or job-level override is specified. */
    public static final RetryPolicy DEFAULT = RetryPolicy.builder()
            .maxAttempts(3)
            .initialDelay(Duration.ofSeconds(30))
            .backoffMultiplier(2.0)
            .maxDelay(Duration.ofMinutes(15))
            .jitterEnabled(true)
            .jitterFactor(0.25)
            .retryOn(Set.of())
            .noRetryOn(Set.of())
            .build();

    /** Aggressive policy for CRITICAL jobs — short delays, many attempts. */
    public static final RetryPolicy CRITICAL = RetryPolicy.builder()
            .maxAttempts(10)
            .initialDelay(Duration.ofSeconds(5))
            .backoffMultiplier(1.5)
            .maxDelay(Duration.ofMinutes(2))
            .jitterEnabled(true)
            .jitterFactor(0.15)
            .retryOn(Set.of())
            .noRetryOn(Set.of())
            .build();

    /** No-retry policy for fire-and-forget jobs. */
    public static final RetryPolicy NO_RETRY = RetryPolicy.builder()
            .maxAttempts(1)
            .initialDelay(Duration.ZERO)
            .backoffMultiplier(1.0)
            .maxDelay(Duration.ZERO)
            .jitterEnabled(false)
            .jitterFactor(0)
            .retryOn(Set.of())
            .noRetryOn(Set.of())
            .build();
}
