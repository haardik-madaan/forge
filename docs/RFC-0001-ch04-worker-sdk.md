# RFC-0001 — Chapter 4: Worker Model & SDK Design

**Status:** DRAFT  
**Chapter:** 04 of 16  
**Previous:** [Job Lifecycle](./RFC-0001-ch03-job-lifecycle.md)  
**Next:** [Kafka Event Architecture](./RFC-0001-ch05-kafka-events.md)

---

## 1. Purpose

This chapter defines the Forge Worker model — what a worker is, how it is built by consuming teams, what the Forge SDK provides, and how the SDK orchestrates the full execution lifecycle so that business engineers only write handler code.

This is the primary developer experience document. It should be reviewed by every team that integrates with Forge.

---

## 2. Problem Statement

Without a well-designed SDK:
- Consuming teams implement Kafka consumers, retry logic, and heartbeats independently, defeating Forge's purpose
- SDK API changes break all consuming teams simultaneously
- Worker reliability depends on how well each team implements their consumer
- Observability is inconsistent across workers

The SDK must make the right way the easy way. It must be opinionated about infrastructure concerns and completely hands-off about business logic.

---

## 3. Design Goals

| Goal | Metric |
|------|--------|
| Minimal handler boilerplate | Handler is a single method: `void execute(JobContext<T> ctx)` |
| Zero Kafka config required | SDK auto-configures consumer group, topic, offset policy |
| Transparent retry | Retry is invisible to handler — handler just throws an exception |
| Built-in observability | Every handler invocation emits metrics, traces, structured logs |
| Thread-safe progress reporting | Concurrent progress reports are serialized without handler coordination |
| Graceful shutdown | In-flight jobs complete; new jobs are rejected during shutdown |
| Version compatibility | SDK is versioned independently of the Forge control plane |

---

## 4. Worker Architecture

A Worker is NOT a Forge internal component. A Worker is a standalone application built by a consuming team using the Forge SDK as a library dependency.

```
┌──────────────────────────────────────────────────────────┐
│                      AI Team Worker Application           │
│                                                           │
│  ┌─────────────────────────────────────────────────────┐  │
│  │                    Forge SDK                         │  │
│  │                                                     │  │
│  │  ┌────────────────────────────────────────────────┐ │  │
│  │  │              KafkaJobConsumer                  │ │  │
│  │  │  • Consumes forge.jobs.{priority} topics       │ │  │
│  │  │  • Manages offset commits                      │ │  │
│  │  │  • Routes to correct JobHandler                │ │  │
│  │  └───────────────────────┬────────────────────────┘ │  │
│  │                          │                          │  │
│  │  ┌───────────────────────▼────────────────────────┐ │  │
│  │  │           JobExecutionEngine                   │ │  │
│  │  │  • Acquires Redis lease (dedup)                │ │  │
│  │  │  • Creates JobContext                          │ │  │
│  │  │  • Invokes handler in managed thread           │ │  │
│  │  │  • Catches exceptions → FAILED                 │ │  │
│  │  │  • Updates job status via Forge API            │ │  │
│  │  └───────────────────────┬────────────────────────┘ │  │
│  │                          │                          │  │
│  │  ┌──────────────┐ ┌──────▼──────┐ ┌─────────────┐ │  │
│  │  │ Heartbeat    │ │ Progress    │ │ Metrics     │ │  │
│  │  │ Reporter     │ │ Reporter    │ │ Emitter     │ │  │
│  │  └──────────────┘ └─────────────┘ └─────────────┘ │  │
│  └─────────────────────────────────────────────────────┘  │
│                          │                                │
│             ┌────────────┼────────────────┐              │
│             ▼            ▼                ▼              │
│  ┌────────────────┐ ┌──────────┐ ┌─────────────────┐    │
│  │ SummaryHandler │ │OCRHandler│ │TranscodeHandler │    │
│  │ (business code)│ │(biz code)│ │  (business code)│    │
│  └────────────────┘ └──────────┘ └─────────────────┘    │
│                   Team's business logic here              │
└──────────────────────────────────────────────────────────┘
```

---

## 5. SDK Maven Dependency

```xml
<dependency>
    <groupId>com.forge</groupId>
    <artifactId>forge-worker-sdk</artifactId>
    <version>1.3.2</version>
</dependency>
```

With Spring Boot auto-configuration, this is the **only dependency** needed.

---

## 6. JobHandler Interface

```java
/**
 * The ONLY interface that consuming teams must implement.
 *
 * @param <T> The payload type. Must be JSON-deserializable.
 *
 * Contract:
 * - If execute() returns normally: job is marked COMPLETED
 * - If execute() throws JobExecutionException(retryable=true): job is marked FAILED, retried
 * - If execute() throws JobExecutionException(retryable=false): job is marked DEAD immediately
 * - If execute() throws any other Throwable: treated as retryable FAILED
 * - Handler MUST NOT catch Forge infrastructure exceptions (CancellationException, etc.)
 */
@FunctionalInterface
public interface JobHandler<T> {
    
    void execute(JobContext<T> context) throws JobExecutionException;
    
    /**
     * Called once when the worker starts up.
     * Use to initialize expensive resources (ML models, DB connections, etc.)
     * Default: no-op
     */
    default void onStartup() {}
    
    /**
     * Called during graceful shutdown.
     * Use to release resources.
     * Default: no-op
     */
    default void onShutdown() {}
    
    /**
     * Return the job type string this handler processes.
     * This MUST match the jobType used by submitters.
     */
    String jobType();
    
    /**
     * Return the Class of the payload type T for deserialization.
     */
    Class<T> payloadType();
}
```

---

## 7. Handler Implementation Example (Consuming Team Code)

```java
/**
 * AI Team's document summarization handler.
 * This is the ONLY code the AI team writes.
 * All infrastructure (Kafka, retry, metrics, heartbeat) is handled by Forge SDK.
 */
@Component
public class DocumentSummaryHandler implements JobHandler<SummaryRequest> {
    
    private final SummarizationService aiService;
    private final SummaryRepository repository;
    
    @Override
    public String jobType() {
        return "AI_DOCUMENT_SUMMARY";
    }
    
    @Override
    public Class<SummaryRequest> payloadType() {
        return SummaryRequest.class;
    }
    
    @Override
    public void execute(JobContext<SummaryRequest> ctx) throws JobExecutionException {
        SummaryRequest request = ctx.getPayload();
        
        ctx.getLogger().info("Starting summarization for documentId={}", request.documentId());
        ctx.reportProgress(5, "Fetching document");
        
        // Check cancellation before expensive operations
        if (ctx.isCancellationRequested()) {
            throw new CancellationException("Job was cancelled before document fetch");
        }
        
        byte[] documentBytes;
        try {
            documentBytes = documentStorage.fetch(request.documentId());
        } catch (StorageException e) {
            // Transient failure — retry
            throw new JobExecutionException("Failed to fetch document", e, true);
        }
        
        ctx.reportProgress(20, "Document fetched, starting AI inference");
        
        // Checkpoint: store document hash so we skip re-fetching on retry
        ctx.setCheckpoint("documentHash", hash(documentBytes));
        
        String summary;
        try {
            summary = aiService.summarize(documentBytes, request.language());
        } catch (ModelUnavailableException e) {
            // Transient AI service failure — retry
            throw new JobExecutionException("AI model unavailable", e, true);
        } catch (InvalidDocumentException e) {
            // Permanent failure — don't retry
            throw new JobExecutionException("Document format unsupported", e, false);
        }
        
        ctx.reportProgress(90, "Summary generated, persisting result");
        
        repository.save(new Summary(request.documentId(), summary, ctx.getJobId()));
        
        ctx.reportProgress(100, "Completed");
        ctx.getLogger().info("Summary completed for documentId={}", request.documentId());
    }
}
```

---

## 8. SDK Auto-Configuration (Spring Boot)

```java
/**
 * Auto-configures the Forge SDK components when forge-worker-sdk is on the classpath.
 * Consuming teams add zero Kafka/Redis configuration — only Forge connection properties.
 */
@AutoConfiguration
@ConditionalOnClass(JobHandler.class)
@EnableConfigurationProperties(ForgeWorkerProperties.class)
public class ForgeWorkerAutoConfiguration {
    
    @Bean
    @ConditionalOnMissingBean
    public KafkaJobConsumer kafkaJobConsumer(
            List<JobHandler<?>> handlers,
            ForgeWorkerProperties props,
            JobExecutionEngine executionEngine,
            KafkaConsumerFactory<String, byte[]> consumerFactory) {
        return new KafkaJobConsumer(handlers, props, executionEngine, consumerFactory);
    }
    
    @Bean
    public JobExecutionEngine jobExecutionEngine(
            ForgeApiClient forgeApiClient,
            RedisWorkerLeaseStore leaseStore,
            MeterRegistry meterRegistry,
            Tracer tracer) {
        return new JobExecutionEngine(forgeApiClient, leaseStore, meterRegistry, tracer);
    }
    
    @Bean
    public HeartbeatReporter heartbeatReporter(
            ForgeApiClient forgeApiClient,
            ForgeWorkerProperties props) {
        return new HeartbeatReporter(forgeApiClient, props);
    }
    
    @Bean
    public ForgeApiClient forgeApiClient(ForgeWorkerProperties props) {
        return new ForgeApiClient(props.getApiUrl(), props.getApiKey());
    }
    
    @Bean
    public WorkerRegistrar workerRegistrar(
            ForgeApiClient forgeApiClient,
            List<JobHandler<?>> handlers,
            ForgeWorkerProperties props) {
        return new WorkerRegistrar(forgeApiClient, handlers, props);
    }
}
```

---

## 9. SDK Configuration Properties

```yaml
# application.yml in consuming team's worker application
forge:
  worker:
    api-url: https://forge.internal.company.com
    api-key: ${FORGE_API_KEY}           # Injected from Kubernetes secret
    namespace: ai-team
    worker-pool: ai-worker-pool
    
    # Kafka configuration (auto-derived; override if needed)
    kafka:
      bootstrap-servers: kafka.internal:9092
      consumer-group-id: forge-${forge.worker.namespace}-${forge.worker.worker-pool}
      max-poll-records: 10              # Tune based on handler duration
      fetch-max-wait-ms: 500
      
    # Execution
    concurrency: 4                      # Thread pool size per worker pod
    job-execution-timeout: PT10M       # Max execution time before TIMED_OUT
    
    # Heartbeat
    heartbeat-interval: PT10S
    heartbeat-timeout: PT60S           # Should be > heartbeat-interval * 3
    
    # Lease
    lease-ttl: PT90S                   # Must be > heartbeat-timeout
    
    # Shutdown
    graceful-shutdown-timeout: PT5M    # Max time to finish in-flight jobs
    
    # Observability
    metrics:
      enabled: true
      tags:
        service: ai-worker
        environment: production
    tracing:
      enabled: true
      sample-rate: 1.0
```

---

## 10. KafkaJobConsumer (SDK Internal)

```java
/**
 * Internal SDK component. Consuming teams never interact with this directly.
 * Implements the Kafka consumption layer with manual offset management.
 */
@Slf4j
public class KafkaJobConsumer {
    
    private final Map<String, JobHandler<?>> handlerRegistry;
    private final JobExecutionEngine executionEngine;
    private final Consumer<String, byte[]> kafkaConsumer;
    
    /**
     * Consumes job messages from Kafka with manual offset management.
     * Offsets are committed ONLY after the job reaches a terminal state.
     * This ensures no message is lost even if the worker crashes mid-execution.
     */
    @Scheduled(fixedDelay = 100)  // Poll every 100ms
    public void pollAndExecute() {
        ConsumerRecords<String, byte[]> records = kafkaConsumer.poll(Duration.ofMillis(100));
        
        for (ConsumerRecord<String, byte[]> record : records) {
            JobMessage message = deserialize(record.value());
            
            // Fetch full job from Forge API to get current state
            // (handles the case where job was cancelled between publish and consume)
            JobDetail jobDetail = forgeApiClient.getJob(message.getJobId());
            
            if (jobDetail.isCancelled() || jobDetail.isExpired()) {
                log.info("Skipping cancelled/expired job: {}", message.getJobId());
                commitOffset(record);
                continue;
            }
            
            // Execute in thread pool
            CompletableFuture
                .runAsync(() -> executionEngine.execute(jobDetail, getHandler(jobDetail.getType())), threadPool)
                .whenComplete((v, ex) -> {
                    // Commit offset only after terminal state is reached
                    commitOffset(record);
                });
        }
    }
    
    /**
     * Graceful shutdown: stop polling, wait for in-flight jobs to complete.
     */
    @PreDestroy
    public void shutdown() {
        log.info("Forge SDK shutdown initiated. Waiting for {} in-flight jobs...", inFlightCount.get());
        kafkaConsumer.wakeup();  // Interrupt poll()
        awaitInFlightCompletion(gracefulShutdownTimeout);
        workerRegistrar.deregister();
    }
}
```

---

## 11. JobExecutionEngine (SDK Internal)

```java
@Slf4j
public class JobExecutionEngine {
    
    public void execute(JobDetail job, JobHandler handler) {
        String leaseKey = "forge:lease:" + job.getId();
        String workerId = workerRegistrar.getWorkerId();
        
        // 1. Acquire distributed lease to prevent duplicate execution
        boolean leased = leaseStore.acquireLease(leaseKey, workerId, leaseTtl);
        if (!leased) {
            log.warn("Could not acquire lease for job {}. Another worker is processing it.", job.getId());
            return;
        }
        
        // 2. Mark job as RUNNING via Forge API
        forgeApiClient.markRunning(job.getId(), workerId);
        
        // 3. Build JobContext with all SDK utilities
        JobContext<?> context = buildJobContext(job, handler);
        
        // 4. Start heartbeat for this job
        HeartbeatHandle heartbeat = heartbeatReporter.startJobHeartbeat(job.getId());
        
        // 5. Emit trace span
        Span span = tracer.spanBuilder("forge.job.execute")
            .setAttribute("job.id", job.getId().toString())
            .setAttribute("job.type", job.getType())
            .setAttribute("job.namespace", job.getNamespace())
            .setAttribute("job.attempt", job.getAttemptCount())
            .startSpan();
        
        Timer.Sample timerSample = Timer.start(meterRegistry);
        
        try (Scope scope = span.makeCurrent()) {
            // 6. Invoke handler
            handler.execute(context);
            
            // 7. Mark COMPLETED
            forgeApiClient.markCompleted(job.getId());
            
            // 8. Record success metrics
            timerSample.stop(successTimer(job.getType(), job.getNamespace()));
            span.setStatus(StatusCode.OK);
            
            log.info("Job {} completed successfully on attempt {}", job.getId(), job.getAttemptCount());
            
        } catch (CancellationException e) {
            forgeApiClient.markCancelled(job.getId(), e.getMessage());
            span.setStatus(StatusCode.OK, "cancelled");
            
        } catch (JobExecutionException e) {
            handleFailure(job, e, span);
            timerSample.stop(failureTimer(job.getType(), job.getNamespace()));
            
        } catch (Throwable e) {
            // Unexpected exception — treat as retryable failure
            handleFailure(job, new JobExecutionException("Unexpected error", e, true), span);
            timerSample.stop(failureTimer(job.getType(), job.getNamespace()));
            
        } finally {
            heartbeat.stop();
            leaseStore.releaseLease(leaseKey, workerId);
            span.end();
        }
    }
    
    private void handleFailure(JobDetail job, JobExecutionException e, Span span) {
        log.error("Job {} failed on attempt {}: {}", job.getId(), job.getAttemptCount(), e.getMessage(), e);
        
        boolean isNonRetryable = !e.isRetryable();
        
        forgeApiClient.markFailed(MarkFailedRequest.builder()
            .jobId(job.getId())
            .errorMessage(e.getMessage())
            .errorClass(e.getCause() != null ? e.getCause().getClass().getName() : e.getClass().getName())
            .errorStackTrace(stackTraceToString(e))
            .nonRetryable(isNonRetryable)
            .build());
        
        span.setStatus(StatusCode.ERROR, e.getMessage());
        span.recordException(e);
    }
}
```

---

## 12. Worker Registration Flow

```
Worker Startup         Forge API                 Redis                    Kafka
     │                     │                       │                        │
     │──register(info)──────►                      │                        │
     │                     │──persist worker────────►                       │
     │                     │──SET heartbeat key─────►                       │
     │◄──{workerId}─────────              TTL=60s  │                        │
     │                     │                       │                        │
     │──subscribe to topics─────────────────────────────────────────────────►
     │◄──assigned partitions────────────────────────────────────────────────│
     │                     │                       │                        │
     │──heartbeat()────────►                      │                        │
     │  (every 10s)        │──SETEX heartbeat key──►                       │
     │                     │     TTL=60s           │                        │
```

---

## 13. Multi-Handler Support

A single worker application can handle multiple job types:

```java
@SpringBootApplication
public class AiWorkerApplication {
    
    public static void main(String[] args) {
        SpringApplication.run(AiWorkerApplication.class, args);
    }
    
    // Spring auto-discovers all @Component beans implementing JobHandler
    // Forge SDK auto-registers all of them with the control plane
}

@Component
public class SummaryHandler implements JobHandler<SummaryRequest> { ... }

@Component
public class OcrHandler implements JobHandler<OcrRequest> { ... }

@Component  
public class TranslationHandler implements JobHandler<TranslationRequest> { ... }
```

The SDK builds an internal `Map<String, JobHandler<?>>` keyed by `jobType()` and routes incoming Kafka messages to the correct handler.

---

## 14. Worker Scaling Strategy

Workers are deployed as Kubernetes Deployments. Scaling is driven by Kafka consumer lag:

```yaml
# KEDA ScaledObject for AI Worker
apiVersion: keda.sh/v1alpha1
kind: ScaledObject
metadata:
  name: ai-worker-scaler
spec:
  scaleTargetRef:
    name: ai-worker-deployment
  minReplicaCount: 2
  maxReplicaCount: 50
  cooldownPeriod: 60
  triggers:
  - type: kafka
    metadata:
      bootstrapServers: kafka.internal:9092
      consumerGroup: forge-ai-team-ai-worker-pool
      topic: forge.jobs.normal
      lagThreshold: "100"    # Scale up when lag > 100 messages per replica
  - type: kafka
    metadata:
      bootstrapServers: kafka.internal:9092
      consumerGroup: forge-ai-team-ai-worker-pool
      topic: forge.jobs.high
      lagThreshold: "20"     # More aggressive scaling for HIGH priority
```

**Scaling formula**: `desiredReplicas = ceil(totalLag / lagThreshold)`

---

## 15. SDK Versioning & Compatibility

| SDK Version | API Version | Breaking Change |
|-------------|-------------|----------------|
| 1.x | v1 | — |
| 2.x | v1, v2 | `JobContext.reportProgress(int, String)` signature change |

**Compatibility policy:**
- The Forge control plane maintains backward compatibility with SDK versions N-2
- SDK deprecation notices are provided at least 2 major releases in advance
- The SDK includes a compatibility header (`X-Forge-SDK-Version`) on all API calls
- The Forge API rejects requests from SDKs older than the minimum supported version (HTTP 426 Upgrade Required)

---

## 16. Security: SDK Authentication

```java
/**
 * The SDK authenticates with Forge API using a namespace-scoped API key.
 * The API key is injected at runtime from Kubernetes secrets.
 * The key is never embedded in code or Docker images.
 */
public class ForgeApiClient {
    
    private final WebClient webClient;
    
    public ForgeApiClient(String apiUrl, String apiKey) {
        this.webClient = WebClient.builder()
            .baseUrl(apiUrl)
            .defaultHeader("X-Forge-API-Key", apiKey)
            .defaultHeader("X-Forge-SDK-Version", SDK_VERSION)
            .filter(ExchangeFilterFunctions.basicAuthentication())
            .filter(tracingFilter())
            .build();
    }
}
```

---

*Next: [Chapter 5 — Kafka Event Architecture](./RFC-0001-ch05-kafka-events.md)*
