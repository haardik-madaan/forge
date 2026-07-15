package com.forge.sdk.config;

import com.forge.sdk.internal.ForgeApiClient;
import com.forge.sdk.internal.JobExecutionEngine;
import com.forge.sdk.internal.WorkerRegistrar;
import com.forge.sdk.JobHandler;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.web.client.RestClient;

import java.util.List;

/**
 * Spring Boot auto-configuration for the Forge Worker SDK.
 *
 * <p>This configuration is triggered automatically when {@code forge-worker-sdk} is on the classpath.
 * Teams do not need to import or reference this class directly.</p>
 *
 * <p>What this auto-configures:</p>
 * <ul>
 *   <li>ForgeApiClient (HTTP client for the Forge control plane)</li>
 *   <li>JobExecutionEngine (orchestrates handler invocation)</li>
 *   <li>WorkerRegistrar (registers and deregisters the worker pod)</li>
 *   <li>Kafka consumers for each priority topic</li>
 * </ul>
 */
@Configuration
@EnableConfigurationProperties(ForgeWorkerProperties.class)
public class ForgeWorkerAutoConfiguration {

    @Bean
    public ForgeApiClient forgeApiClient(ForgeWorkerProperties props) {
        RestClient restClient = RestClient.builder()
                .baseUrl(props.getApiUrl())
                .defaultHeader("X-Forge-API-Key", props.getApiKey())
                .defaultHeader("User-Agent", "forge-worker-sdk/1.0")
                .build();
        return new ForgeApiClient(restClient, props);
    }

    @Bean
    public JobExecutionEngine jobExecutionEngine(List<JobHandler<?>> handlers,
                                                  ForgeApiClient forgeApiClient,
                                                  StringRedisTemplate redisTemplate,
                                                  ForgeWorkerProperties props,
                                                  MeterRegistry meterRegistry) {
        return new JobExecutionEngine(handlers, forgeApiClient, redisTemplate, props, meterRegistry);
    }

    @Bean(initMethod = "register", destroyMethod = "deregister")
    public WorkerRegistrar workerRegistrar(ForgeApiClient forgeApiClient,
                                           JobExecutionEngine executionEngine,
                                           ForgeWorkerProperties props) {
        return new WorkerRegistrar(forgeApiClient, executionEngine, props);
    }

    @Bean
    @ConditionalOnMissingBean
    public MeterRegistry meterRegistry() {
        return new SimpleMeterRegistry();
    }
}
