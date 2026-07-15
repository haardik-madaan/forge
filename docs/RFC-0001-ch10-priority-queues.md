# RFC-0001 — Chapter 10: Priority Queue System

**Status:** DRAFT  
**Chapter:** 10 of 16  
**Previous:** [Job Persistence & Outbox](./RFC-0001-ch09-persistence-outbox.md)  
**Next:** [REST API & Authentication](./RFC-0001-ch11-api-auth.md)

---

## 1. Purpose

This chapter defines Forge's priority queue system — how jobs are classified into priority tiers, how those tiers map to Kafka topics, how workers allocate capacity across tiers, and how the system prevents low-priority work from starving high-priority work.

---

## 2. Problem Statement

Without priority lanes, a burst of LOW priority notification jobs can fill the Kafka consumer thread pool, causing CRITICAL payment jobs to wait. This is unacceptable in a multi-tenant platform serving hundreds of engineering teams.

Priority must be a first-class platform feature, not an afterthought.

---

## 3. Priority Tiers

| Priority | Name | Description | Target Latency (dispatch to start) | Typical Use Cases |
|----------|------|-------------|-------------------------------------|------------------|
| P0 | `CRITICAL` | Highest priority. Never starve. | < 1 second | Payment processing, security alerts, SLA-bound events |
| P1 | `HIGH` | Elevated priority. Minimal wait. | < 5 seconds | Invoice generation, user notifications, webhook delivery |
| P2 | `NORMAL` | Standard priority. Best effort within SLA. | < 30 seconds | Report generation, email, data sync |
| P3 | `LOW` | Background work. May wait during peak. | < 5 minutes | Batch analytics, archival, AI training data prep |

---

## 4. Priority Implementation

### 4.1 Separate Kafka Topics Per Priority

Each priority has a dedicated Kafka topic. This is the **only** correct way to implement priority in a Kafka-based system. Priority within a single topic is impossible without message ordering violation or consumer starvation.

```
forge.jobs.critical  →  12 partitions  (replication=3, min.insync=2)
forge.jobs.high      →  24 partitions
forge.jobs.normal    →  48 partitions
forge.jobs.low       →  12 partitions
```

Topic partition count reflects expected relative volume. NORMAL typically has the highest throughput.

### 4.2 Thread Pool Allocation Per Priority

Each worker pod allocates its thread pool capacity across priority topics:

```java
@Configuration
public class PriorityThreadPoolConfig {
    
    /**
     * Default thread allocation:
     * - CRITICAL: 40% of total threads (never drops below 1 thread)
     * - HIGH:     30% of total threads
     * - NORMAL:   20% of total threads
     * - LOW:      10% of total threads
     *
     * These ratios are configurable per namespace.
     */
    public Map<Priority, Integer> computeThreadAllocation(int totalConcurrency) {
        return Map.of(
            Priority.CRITICAL, Math.max(1, (int)(totalConcurrency * 0.40)),
            Priority.HIGH,     Math.max(1, (int)(totalConcurrency * 0.30)),
            Priority.NORMAL,   Math.max(1, (int)(totalConcurrency * 0.20)),
            Priority.LOW,      Math.max(1, (int)(totalConcurrency * 0.10))
        );
    }
}

/**
 * Each priority has a dedicated ConsumerContainerFactory
 * with its own thread pool. This prevents HOW priority consumers
 * from monopolizing threads needed by CRITICAL consumers.
 */
@Bean
public ConcurrentMessageListenerContainer<String, byte[]> criticalJobConsumer(
        ConsumerFactory<String, byte[]> consumerFactory,
        ForgeWorkerProperties props) {
    
    ContainerProperties containerProps = new ContainerProperties("forge.jobs.critical");
    containerProps.setMessageListener(new JobMessageListener(Priority.CRITICAL));
    
    ConcurrentMessageListenerContainer<String, byte[]> container = 
        new ConcurrentMessageListenerContainer<>(consumerFactory, containerProps);
    
    // CRITICAL gets dedicated threads regardless of other priorities
    container.setConcurrency(props.getCriticalConcurrency());
    
    return container;
}
```

### 4.3 Priority-Aware Kafka Partition Assignment

```
Worker Pod with concurrency=10:
  
  Thread Pool:
  ┌──────────────────────────────────┐
  │ T1 │ T2 │ T3 │ T4 │  CRITICAL  │  4 threads
  ├──────────────────────────────────┤
  │ T5 │ T6 │ T7 │           HIGH  │  3 threads
  ├──────────────────────────────────┤
  │ T8 │ T9 │               NORMAL │  2 threads
  ├──────────────────────────────────┤
  │T10 │                      LOW  │  1 thread
  └──────────────────────────────────┘

  Kafka Consumer Groups (separate group per priority):
  forge-ai-team-ai-worker-critical → assigned to T1-T4
  forge-ai-team-ai-worker-high     → assigned to T5-T7
  forge-ai-team-ai-worker-normal   → assigned to T8-T9
  forge-ai-team-ai-worker-low      → assigned to T10
```

---

## 5. Priority Escalation

Forge supports automatic priority escalation when a job has been waiting too long:

```java
/**
 * Escalates jobs that have been in QUEUED state beyond their SLA threshold.
 * Runs every minute. Escalated jobs are re-published to a higher priority topic.
 */
@Component
public class PriorityEscalator {
    
    private static final Map<Priority, Duration> ESCALATION_THRESHOLDS = Map.of(
        Priority.NORMAL, Duration.ofMinutes(5),    // NORMAL → HIGH after 5 min wait
        Priority.LOW,    Duration.ofMinutes(15)    // LOW → NORMAL after 15 min wait
    );
    
    @Scheduled(fixedDelay = 60000)
    public void escalateStaleJobs() {
        ESCALATION_THRESHOLDS.forEach((priority, threshold) -> {
            Instant cutoff = Instant.now().minus(threshold);
            
            List<Job> staleJobs = jobRepository.findQueuedJobsWithPriorityOlderThan(
                priority, cutoff, 100
            );
            
            for (Job job : staleJobs) {
                Priority escalatedPriority = priority.escalate();  // NORMAL→HIGH, LOW→NORMAL
                
                // Re-publish to higher priority topic
                outboxRepository.save(OutboxRecord.forEscalation(job, escalatedPriority));
                
                // Update job priority in DB
                jobRepository.updatePriority(job.getId(), escalatedPriority);
                
                meterRegistry.counter("forge.job.escalated",
                    "from_priority", priority.name(),
                    "to_priority", escalatedPriority.name(),
                    "namespace", job.getNamespace()).increment();
                
                log.info("Job {} escalated from {} to {} after {} wait",
                    job.getId(), priority, escalatedPriority, threshold);
            }
        });
    }
}
```

**Note:** Priority escalation publishes the job to both the original topic AND the new topic. When a worker picks up the higher-priority copy, it acquires the Redis lease. If the lower-priority copy is picked up later, the lease acquisition fails and the duplicate is discarded.

---

## 6. Quota Enforcement Per Namespace Per Priority

Teams cannot monopolize CRITICAL queue capacity:

```java
@Service
public class QuotaEnforcer {
    
    public void enforce(JobSubmitRequest request) {
        Namespace namespace = namespaceRepository.findById(request.getNamespace()).orElseThrow();
        
        // 1. Rate limit: jobs per minute
        String rateLimitKey = "forge:ratelimit:" + request.getNamespace() + ":" + 
            System.currentTimeMillis() / 60000;  // Current minute bucket
        
        Long count = redisTemplate.opsForValue().increment(rateLimitKey);
        redisTemplate.expire(rateLimitKey, Duration.ofSeconds(70));  // Expire after 70s
        
        if (count > namespace.getQuota().getMaxJobsPerMinute()) {
            throw new QuotaExceededException(
                "Rate limit exceeded for namespace %s: %d jobs/min (limit: %d)"
                    .formatted(request.getNamespace(), count, namespace.getQuota().getMaxJobsPerMinute())
            );
        }
        
        // 2. Concurrency limit: max concurrent jobs
        int activeJobs = jobRepository.countActiveJobsByNamespace(request.getNamespace());
        if (activeJobs >= namespace.getQuota().getMaxConcurrentJobs()) {
            throw new QuotaExceededException(
                "Concurrency limit exceeded for namespace %s: %d active jobs (limit: %d)"
                    .formatted(request.getNamespace(), activeJobs, namespace.getQuota().getMaxConcurrentJobs())
            );
        }
        
        // 3. CRITICAL priority: namespace must be explicitly granted CRITICAL access
        if (request.getPriority() == Priority.CRITICAL && 
                !namespace.hasPermission("SUBMIT_CRITICAL_JOBS")) {
            throw new AuthorizationException(
                "Namespace %s is not authorized to submit CRITICAL priority jobs"
                    .formatted(request.getNamespace())
            );
        }
        
        // 4. Payload size limit
        int payloadSize = request.getPayload().toString().getBytes(UTF_8).length;
        if (payloadSize > namespace.getQuota().getMaxJobPayloadSizeBytes()) {
            throw new PayloadTooLargeException(payloadSize, namespace.getQuota().getMaxJobPayloadSizeBytes());
        }
    }
}
```

---

## 7. Priority-Based KEDA Scaling

Each priority tier has different scaling aggressiveness:

```yaml
# CRITICAL jobs: scale very aggressively
---
apiVersion: keda.sh/v1alpha1
kind: ScaledObject
metadata:
  name: worker-critical-scaler
spec:
  scaleTargetRef:
    name: ai-worker-deployment
  minReplicaCount: 3              # Never scale below 3 for critical
  maxReplicaCount: 50
  cooldownPeriod: 30              # Short cooldown for critical
  triggers:
  - type: kafka
    metadata:
      topic: forge.jobs.critical
      lagThreshold: "5"           # Scale up for even small lag

---
# LOW jobs: scale conservatively
apiVersion: keda.sh/v1alpha1
kind: ScaledObject
metadata:
  name: worker-low-scaler
spec:
  minReplicaCount: 1
  maxReplicaCount: 10
  cooldownPeriod: 300             # Long cooldown — LOW jobs can wait
  triggers:
  - type: kafka
    metadata:
      topic: forge.jobs.low
      lagThreshold: "500"         # Only scale when significantly behind
```

---

## 8. Priority Monitoring Metrics

```java
// Gauge: current queue depth per priority
Gauge.builder("forge.queue.depth", () -> kafkaLagMonitor.getLag(Priority.CRITICAL))
    .tag("priority", "critical").register(meterRegistry);

// Histogram: time jobs spend in QUEUED state (dispatch latency) per priority
Timer.builder("forge.job.queue_time")
    .tag("priority", job.getPriority().name())
    .publishPercentiles(0.5, 0.95, 0.99)
    .register(meterRegistry);

// Counter: priority escalations
Counter.builder("forge.job.escalated")
    .tag("from_priority", "normal")
    .tag("to_priority", "high")
    .register(meterRegistry);
```

**Grafana Dashboard Panels for Priority:**
- Queue depth per priority (real-time bar chart)
- p99 queue wait time per priority (time series)
- Escalation rate (jobs escalated per minute)
- Worker thread utilization per priority (heatmap)

---

## 9. API: Priority Assignment

```
# Submit with priority
POST /v1/jobs
{
  "type": "PAYMENT_RECONCILIATION",
  "namespace": "payments-team",
  "priority": "CRITICAL",    ← Client specifies priority
  "payload": { ... }
}

# Priority validation:
# - Client specifies priority in request
# - Forge validates namespace has permission for requested priority
# - CRITICAL priority requires explicit namespace grant
# - Unknown priority values → HTTP 400

# Override priority (admin only)
PATCH /v1/jobs/{jobId}
{
  "priority": "CRITICAL",
  "reason": "SLA breach imminent"
}
```

---

## 10. Edge Cases

| Edge Case | Handling |
|-----------|----------|
| All worker threads occupied by LOW jobs when CRITICAL arrives | Cannot happen: separate thread pools per priority |
| CRITICAL topic partition count too low for burst | Alert fires when CRITICAL lag > threshold; admin can increase partitions (requires Kafka partition reassignment) |
| Team submits CRITICAL job without permission | HTTP 403 Forbidden; audit log records the attempt |
| Priority escalation creates duplicate execution | Redis lease prevents double execution; only first worker to acquire lease processes the job |
| NORMAL topic lag is permanently high | Auto-scaling kicks in; if workers cannot keep up, namespace quota is reduced temporarily |

---

*Next: [Chapter 11 — REST API & Authentication](./RFC-0001-ch11-api-auth.md)*
