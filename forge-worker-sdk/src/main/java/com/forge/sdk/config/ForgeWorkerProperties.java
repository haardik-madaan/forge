package com.forge.sdk.config;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;

/**
 * Configuration properties for the Forge Worker SDK.
 *
 * <p>All properties are prefixed with {@code forge.worker} in the consuming application's
 * {@code application.yml}. Example configuration:</p>
 *
 * <pre>
 * forge:
 *   worker:
 *     api-url: https://forge.internal.company.com
 *     api-key: forge_live_...
 *     namespace: ai-team
 *     worker-pool: ai-worker-pool
 *     concurrency: 4
 *     heartbeat-interval: 15s
 * </pre>
 */
@Data
@ConfigurationProperties(prefix = "forge.worker")
public class ForgeWorkerProperties {

    /** Forge API base URL. Required. */
    private String apiUrl;

    /** API key for authenticating with the Forge API. Required. */
    private String apiKey;

    /** Namespace of this worker (must match API key's namespace). Required. */
    private String namespace;

    /** Worker pool name. All replicas of this deployment share the same pool. */
    private String workerPool = "default-pool";

    /**
     * Total number of job execution threads across all priorities.
     * Distributed across priority topics per {@link PriorityThreadConfig}.
     */
    private int concurrency = 4;

    /** How often the SDK sends a heartbeat to the Forge API. */
    private Duration heartbeatInterval = Duration.ofSeconds(15);

    /** Redis TTL for job execution leases. Must be > heartbeatInterval. */
    private Duration leaseTtl = Duration.ofSeconds(90);

    /** Kafka consumer group ID prefix. Actual group = "{namespace}-{workerPool}-{priority}". */
    private String consumerGroupPrefix = null;  // Defaults to namespace + workerPool

    /** Whether to enable metrics reporting. */
    private boolean metricsEnabled = true;

    public String getConsumerGroup(String priority) {
        String prefix = consumerGroupPrefix != null ? consumerGroupPrefix
                : (namespace + "-" + workerPool);
        return prefix + "-" + priority.toLowerCase();
    }
}
