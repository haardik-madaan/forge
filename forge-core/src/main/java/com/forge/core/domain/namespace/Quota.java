package com.forge.core.domain.namespace;

import lombok.Builder;
import lombok.Value;

/**
 * Resource limits enforced per namespace.
 *
 * <p>All quotas are hard limits. Exceeding them results in HTTP 429.</p>
 */
@Value
@Builder(toBuilder = true)
public class Quota {

    /** Maximum job submissions per minute (rate limit). Default: 1,000. */
    int maxJobsPerMinute;

    /** Maximum concurrent active jobs (QUEUED + RUNNING). Default: 200. */
    int maxConcurrentJobs;

    /** Maximum serialized payload size in bytes. Default: 1MB. */
    int maxPayloadSizeBytes;

    /** Number of days to retain terminal job records. Default: 30. */
    int maxRetentionDays;

    /** Maximum number of worker pools this namespace may register. Default: 10. */
    int maxWorkerPools;

    /** Number of DLQ entries that triggers a high-DLQ alert. Default: 10. */
    int dlqAlertThreshold;

    public static Quota defaultQuota() {
        return Quota.builder()
                .maxJobsPerMinute(1_000)
                .maxConcurrentJobs(200)
                .maxPayloadSizeBytes(1_048_576)  // 1MB
                .maxRetentionDays(30)
                .maxWorkerPools(10)
                .dlqAlertThreshold(10)
                .build();
    }
}
