package com.forge.application.namespace;

import com.forge.core.domain.job.Priority;
import com.forge.core.domain.namespace.Namespace;
import com.forge.core.exception.QuotaExceededException;
import com.forge.core.port.repository.JobRepository;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.time.Duration;

/**
 * Enforces resource quotas for a namespace before allowing job submission.
 *
 * <p>Three quota dimensions are checked:</p>
 * <ol>
 *   <li><b>Rate limit</b>: Maximum jobs submitted per minute (enforced via Redis sliding window)</li>
 *   <li><b>Concurrency</b>: Maximum concurrent active jobs (enforced via DB count query)</li>
 *   <li><b>Payload size</b>: Maximum serialized payload bytes (enforced in-memory)</li>
 *   <li><b>CRITICAL authorization</b>: Namespace must have {@code criticalPriorityEnabled}</li>
 * </ol>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class QuotaEnforcer {

    private final JobRepository jobRepository;
    private final StringRedisTemplate redisTemplate;
    private final MeterRegistry meterRegistry;

    /**
     * Validates all quotas for the given namespace and submission parameters.
     *
     * @throws QuotaExceededException if any quota is violated
     */
    public void enforce(Namespace namespace, Priority priority, byte[] payloadBytes) {

        // 1. Rate limit: jobs per minute via Redis counter
        enforceRateLimit(namespace);

        // 2. Concurrency: max active jobs
        enforceConcurrencyLimit(namespace);

        // 3. Payload size
        enforcePayloadSize(namespace, payloadBytes);

        // 4. CRITICAL priority authorization
        if (priority == Priority.CRITICAL && !namespace.canSubmitCritical()) {
            meterRegistry.counter("forge.quota.critical_denied",
                    "namespace", namespace.getId()).increment();
            throw new QuotaExceededException(
                    "Namespace '%s' is not authorised to submit CRITICAL priority jobs"
                            .formatted(namespace.getId()));
        }
    }

    private void enforceRateLimit(Namespace namespace) {
        // Per-minute sliding window in Redis: key = forge:ratelimit:{ns}:{epoch-minute}
        long epochMinute = System.currentTimeMillis() / 60_000;
        String key = "forge:ratelimit:" + namespace.getId() + ":" + epochMinute;

        Long count = redisTemplate.opsForValue().increment(key);
        // Expire after 70 seconds (slight buffer past 1-minute window)
        if (count != null && count == 1) {
            redisTemplate.expire(key, Duration.ofSeconds(70));
        }

        int limit = namespace.getQuota().getMaxJobsPerMinute();
        if (count != null && count > limit) {
            meterRegistry.counter("forge.quota.rate_limit_exceeded",
                    "namespace", namespace.getId()).increment();
            throw new QuotaExceededException(
                    "Rate limit exceeded for namespace '%s': %d/%d jobs/min"
                            .formatted(namespace.getId(), count, limit));
        }
    }

    private void enforceConcurrencyLimit(Namespace namespace) {
        int activeJobs = jobRepository.countActiveJobsByNamespace(namespace.getId());
        int limit = namespace.getQuota().getMaxConcurrentJobs();

        if (activeJobs >= limit) {
            meterRegistry.counter("forge.quota.concurrency_exceeded",
                    "namespace", namespace.getId()).increment();
            throw new QuotaExceededException(
                    "Concurrency limit exceeded for namespace '%s': %d/%d active jobs"
                            .formatted(namespace.getId(), activeJobs, limit));
        }
    }

    private void enforcePayloadSize(Namespace namespace, byte[] payloadBytes) {
        if (payloadBytes == null) return;

        int size = payloadBytes.length;
        int limit = namespace.getQuota().getMaxPayloadSizeBytes();

        if (size > limit) {
            throw new QuotaExceededException(
                    "Payload size %d bytes exceeds namespace limit of %d bytes for '%s'"
                            .formatted(size, limit, namespace.getId()));
        }
    }
}
