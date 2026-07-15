package com.forge.application.job;

import com.forge.core.domain.job.RetryPolicy;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;
import java.util.Random;

/**
 * Computes the delay before the next retry attempt using exponential backoff with optional jitter.
 *
 * <p>Backoff formula:</p>
 * <pre>
 *   delay = min(initialDelay × (backoffMultiplier ^ attemptNumber), maxDelay)
 * </pre>
 *
 * <p>With jitter (when {@code jitterEnabled = true}):</p>
 * <pre>
 *   jitter  = delay × jitterFactor × random(-1, 1)
 *   actual  = max(0, delay + jitter)
 * </pre>
 *
 * <p>The jitter prevents retry storms where many workers fail simultaneously
 * and then all retry at exactly the same time, creating a thundering herd.</p>
 */
@Component
public class BackoffCalculator {

    private final Random random = new Random();

    /**
     * Computes the absolute time of the next retry attempt.
     *
     * @param attemptNumber the number of attempts already made (1-based)
     * @param policy        the effective retry policy
     * @return the instant at which the next attempt should be dispatched
     */
    public Instant computeNextAttemptAt(int attemptNumber, RetryPolicy policy) {
        Duration delay = computeDelay(attemptNumber, policy);
        return Instant.now().plus(delay);
    }

    /**
     * Computes the delay duration (with jitter applied).
     */
    public Duration computeDelay(int attemptNumber, RetryPolicy policy) {
        // Base exponential: initialDelay × multiplier^attempt
        // Use (attemptNumber - 1) so attempt 1 uses initialDelay directly
        double rawMs = policy.getInitialDelay().toMillis()
                * Math.pow(policy.getBackoffMultiplier(), Math.max(0, attemptNumber - 1));

        // Cap at maxDelay
        double cappedMs = Math.min(rawMs, policy.getMaxDelay().toMillis());

        // Apply jitter
        double finalMs = cappedMs;
        if (policy.isJitterEnabled() && policy.getJitterFactor() > 0) {
            // Random value in range [-jitterRange, +jitterRange]
            double jitterRange = cappedMs * policy.getJitterFactor();
            double jitter = (random.nextDouble() * 2.0 - 1.0) * jitterRange;
            finalMs = Math.max(0, cappedMs + jitter);
        }

        return Duration.ofMillis((long) finalMs);
    }
}
