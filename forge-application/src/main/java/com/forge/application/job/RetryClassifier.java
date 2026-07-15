package com.forge.application.job;

import com.forge.core.domain.job.Job;
import com.forge.core.domain.job.RetryPolicy;
import lombok.Builder;
import lombok.Value;
import org.springframework.stereotype.Component;

import java.time.Instant;

/**
 * Classifies a failed job attempt as either retryable (→ RETRYING) or non-retryable (→ DEAD).
 *
 * <p>Classification rules (applied in order):</p>
 * <ol>
 *   <li>Handler explicitly declared the failure as non-retryable → DEAD</li>
 *   <li>Exception class is in the {@code noRetryOn} blacklist → DEAD</li>
 *   <li>Max attempt count reached → DEAD</li>
 *   <li>Exception class is NOT in {@code retryOn} whitelist (when whitelist is non-empty) → DEAD</li>
 *   <li>Otherwise → RETRYING with computed backoff delay</li>
 * </ol>
 */
@Component
public class RetryClassifier {

    private final BackoffCalculator backoffCalculator;

    public RetryClassifier(BackoffCalculator backoffCalculator) {
        this.backoffCalculator = backoffCalculator;
    }

    /**
     * Classifies the failed job and returns the retry decision.
     *
     * @param job            the failed job
     * @param errorClass     fully-qualified class name of the exception that caused the failure
     * @param explicitlyNonRetryable true if the handler declared the failure as non-retryable
     * @param policy         the effective retry policy
     */
    public RetryDecision classify(Job job, String errorClass,
                                  boolean explicitlyNonRetryable, RetryPolicy policy) {

        // Rule 1: Handler declared non-retryable
        if (explicitlyNonRetryable) {
            return RetryDecision.dead("Handler declared failure as non-retryable");
        }

        // Rule 2: Exception in noRetryOn blacklist
        if (isInNoRetryList(errorClass, policy)) {
            return RetryDecision.dead("Exception class in noRetryOn policy: " + errorClass);
        }

        // Rule 3: Max attempts exhausted
        if (job.getAttemptCount() >= job.getMaxAttempts()) {
            return RetryDecision.dead("Max attempts (%d) exhausted after %d attempts"
                    .formatted(job.getMaxAttempts(), job.getAttemptCount()));
        }

        // Rule 4: Exception not in retryOn whitelist (when whitelist is non-empty)
        if (!policy.getRetryOn().isEmpty() && !isInRetryList(errorClass, policy)) {
            return RetryDecision.dead("Exception not in retryOn whitelist: " + errorClass);
        }

        // Eligible for retry — compute backoff
        Instant nextAttemptAt = backoffCalculator.computeNextAttemptAt(job.getAttemptCount(), policy);
        return RetryDecision.retry(nextAttemptAt);
    }

    private boolean isInNoRetryList(String errorClass, RetryPolicy policy) {
        return policy.getNoRetryOn().stream()
                .anyMatch(cls -> isAssignableFrom(errorClass, cls));
    }

    private boolean isInRetryList(String errorClass, RetryPolicy policy) {
        return policy.getRetryOn().stream()
                .anyMatch(cls -> isAssignableFrom(errorClass, cls));
    }

    /**
     * Simple string-based check. A full implementation would use class loading,
     * but for clarity and testability we match on exact class name or prefix.
     */
    private boolean isAssignableFrom(String actualClass, String configuredClass) {
        return actualClass != null && (actualClass.equals(configuredClass)
                || actualClass.startsWith(configuredClass + "$"));
    }

    // ─── Decision Result ─────────────────────────────────────────────────────

    @Value
    @Builder
    public static class RetryDecision {
        boolean shouldRetry;
        Instant nextAttemptAt;   // Non-null when shouldRetry = true
        String deadReason;       // Non-null when shouldRetry = false

        public boolean shouldDead() {
            return !shouldRetry;
        }

        public static RetryDecision retry(Instant nextAttemptAt) {
            return RetryDecision.builder().shouldRetry(true).nextAttemptAt(nextAttemptAt).build();
        }

        public static RetryDecision dead(String reason) {
            return RetryDecision.builder().shouldRetry(false).deadReason(reason).build();
        }
    }
}
