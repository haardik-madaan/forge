# RFC-0001 — Chapter 5: Kafka Event Architecture

**Status:** DRAFT  
**Chapter:** 05 of 16  
**Previous:** [Worker Model & SDK](./RFC-0001-ch04-worker-sdk.md)  
**Next:** [Scheduling Engine](./RFC-0001-ch06-scheduling.md)

---

## 1. Purpose

This chapter defines the complete Kafka topology for Forge — every topic, its partitioning strategy, retention policy, message schema, consumer group design, and the reasoning behind each decision.

Kafka is Forge's central nervous system. Incorrect Kafka design causes data loss, ordering violations, and scaling failures that are extremely difficult to recover from in production.

---

## 2. Problem Statement

Kafka topics are not just queues. They are the primary contract between producers and consumers. Misdesigned topics cause:
- **Over-partitioning**: Wasted broker resources, rebalance storms
- **Under-partitioning**: Throughput ceiling, hot spots
- **Wrong retention**: Jobs lost before processing, or disk exhausted
- **Wrong key strategy**: Ordering violated or load imbalanced
- **Mixed concerns**: Priority jobs competing with low-priority jobs on the same topic

---

## 3. Design Decisions

### Decision 1: Priority-Based Topic Separation

**Why:** If CRITICAL payment jobs and LOW notification jobs share the same Kafka topic, a burst of LOW priority jobs causes HOW priority consumers to starve due to lag.

**Solution:** Four separate Kafka topics, one per priority tier. Workers subscribe to all four with different thread allocations:

```
forge.jobs.critical   → 12 partitions  → CRITICAL consumer thread pool (4 threads/pod)
forge.jobs.high       → 24 partitions  → HIGH consumer thread pool (4 threads/pod)
forge.jobs.normal     → 48 partitions  → NORMAL consumer thread pool (4 threads/pod)
forge.jobs.low        → 12 partitions  → LOW consumer thread pool (1 thread/pod)
```

Workers allocate more polling capacity to higher-priority topics. This is configurable per worker.

### Decision 2: Namespace-Based Partition Key

**Why:** Using `namespace` as the Kafka partition key ensures all jobs from the same team go to the same partition group, maintaining ordering within a namespace.

**Trade-off:** Hot namespaces (e.g., notifications-team with very high throughput) can create partition hot spots. Mitigation: use `namespace + jobType` as composite key with consistent hashing.

### Decision 3: Separate Lifecycle Event Topic

**Why:** Job status change events (COMPLETED, FAILED, etc.) should not be mixed with job dispatch messages. Mixing them creates consumer confusion and makes replay dangerous (replaying the dispatch topic would re-execute jobs; replaying the lifecycle topic would not).

### Decision 4: DLQ Per Priority Level

**Why:** A DLQ for CRITICAL jobs must be separate from a DLQ for LOW priority jobs. This enables operators to prioritize DLQ review and reprocessing based on business impact.

---

## 4. Complete Kafka Topic Inventory

### 4.1 Job Dispatch Topics

| Topic | Partitions | Retention | Replication | Purpose |
|-------|------------|-----------|-------------|---------|
| `forge.jobs.critical` | 12 | 48h | 3 | CRITICAL priority job dispatch |
| `forge.jobs.high` | 24 | 48h | 3 | HIGH priority job dispatch |
| `forge.jobs.normal` | 48 | 48h | 3 | NORMAL priority job dispatch |
| `forge.jobs.low` | 12 | 48h | 3 | LOW priority job dispatch |
| `forge.jobs.scheduled` | 6 | 24h | 3 | Delayed/scheduled job dispatch from Scheduler |
| `forge.jobs.retry` | 24 | 72h | 3 | Jobs awaiting retry (written by Retry Engine) |
| `forge.jobs.dlq.critical` | 6 | 30d | 3 | Dead jobs from CRITICAL lane |
| `forge.jobs.dlq.high` | 6 | 30d | 3 | Dead jobs from HIGH lane |
| `forge.jobs.dlq.normal` | 12 | 30d | 3 | Dead jobs from NORMAL lane |
| `forge.jobs.dlq.low` | 6 | 30d | 3 | Dead jobs from LOW lane |

### 4.2 Event Topics

| Topic | Partitions | Retention | Replication | Purpose |
|-------|------------|-----------|-------------|---------|
| `forge.events.job-lifecycle` | 12 | 7d | 3 | All job state change events |
| `forge.events.worker-heartbeat` | 6 | 1d | 3 | Worker registration and heartbeat events |
| `forge.events.scheduler` | 3 | 3d | 3 | Scheduler trigger events |
| `forge.events.audit` | 6 | 90d | 3 | Security audit events (immutable) |

---

## 5. Message Schemas (Avro/JSON)

### 5.1 Job Dispatch Message

```json
{
  "$schema": "forge/job-dispatch/v1",
  "jobId": "550e8400-e29b-41d4-a716-446655440000",
  "namespace": "ai-team",
  "type": "AI_DOCUMENT_SUMMARY",
  "priority": "HIGH",
  "payload": {
    "documentId": "doc-123",
    "language": "en"
  },
  "correlationId": "trace-abc123",
  "parentJobId": null,
  "attemptNumber": 1,
  "maxAttempts": 5,
  "idempotencyKey": "summary-doc-123-v2",
  "tags": {
    "tenantId": "acme-corp",
    "triggeredBy": "upload-webhook"
  },
  "retryPolicy": {
    "initialDelaySeconds": 30,
    "backoffMultiplier": 2.0,
    "maxDelaySeconds": 900,
    "jitterEnabled": true
  },
  "scheduledAt": null,
  "expiresAt": "2026-07-12T12:00:00Z",
  "dispatchedAt": "2026-07-11T10:00:00Z",
  "schemaVersion": "1"
}
```

### 5.2 Job Lifecycle Event

```json
{
  "$schema": "forge/job-lifecycle-event/v1",
  "eventId": "evt-7f3a2c1b",
  "eventType": "JOB_COMPLETED",
  "jobId": "550e8400-e29b-41d4-a716-446655440000",
  "namespace": "ai-team",
  "jobType": "AI_DOCUMENT_SUMMARY",
  "priority": "HIGH",
  "workerId": "ai-worker-7d9f2b-xyz",
  "workerHost": "ai-worker-deployment-7d9f2b",
  "attemptNumber": 1,
  "previousStatus": "RUNNING",
  "currentStatus": "COMPLETED",
  "correlationId": "trace-abc123",
  "durationMs": 4821,
  "errorDetails": null,
  "occurredAt": "2026-07-11T10:00:04.821Z",
  "schemaVersion": "1"
}
```

### 5.3 Job Failed Event (with error details)

```json
{
  "$schema": "forge/job-lifecycle-event/v1",
  "eventId": "evt-8a4c3d2e",
  "eventType": "JOB_FAILED",
  "jobId": "550e8400-e29b-41d4-a716-446655440000",
  "namespace": "ai-team",
  "jobType": "AI_DOCUMENT_SUMMARY",
  "priority": "HIGH",
  "workerId": "ai-worker-7d9f2b-xyz",
  "attemptNumber": 2,
  "previousStatus": "RUNNING",
  "currentStatus": "FAILED",
  "correlationId": "trace-abc123",
  "durationMs": 312,
  "errorDetails": {
    "errorMessage": "AI model unavailable",
    "errorClass": "com.company.ai.ModelUnavailableException",
    "retryable": true,
    "nextRetryAt": "2026-07-11T10:02:00Z"
  },
  "occurredAt": "2026-07-11T10:01:00.312Z",
  "schemaVersion": "1"
}
```

### 5.4 Worker Heartbeat Event

```json
{
  "$schema": "forge/worker-heartbeat/v1",
  "eventType": "HEARTBEAT",
  "workerId": "ai-worker-7d9f2b-xyz",
  "workerPool": "ai-worker-pool",
  "namespace": "ai-team",
  "host": "ai-worker-deployment-7d9f2b",
  "activeJobCount": 3,
  "activeJobIds": [
    "550e8400-e29b-41d4-a716-446655440000",
    "660f9511-f30c-52e5-b827-557766551111",
    "770a0622-040d-63f6-c938-668877662222"
  ],
  "sdkVersion": "1.3.2",
  "uptimeSeconds": 3661,
  "occurredAt": "2026-07-11T10:01:10Z",
  "schemaVersion": "1"
}
```

---

## 6. Consumer Group Design

### 6.1 Consumer Group Naming Convention

```
forge-{namespace}-{workerPool}-{priority}

Examples:
forge-ai-team-ai-worker-pool-critical
forge-ai-team-ai-worker-pool-high
forge-ai-team-ai-worker-pool-normal
forge-ai-team-ai-worker-pool-low
forge-payments-payments-worker-pool-critical
```

**Why separate groups per priority?** Independent consumer group offset tracking means a lag spike on NORMAL jobs does not affect the committed offset of CRITICAL jobs.

### 6.2 Consumer Group Isolation

```
┌───────────────────────────────────────────────────────────┐
│  forge.jobs.normal (48 partitions)                        │
│                                                           │
│  Partitions 0–23  → forge-ai-team-ai-worker-pool-normal  │
│  Partitions 24–47 → (unassigned / future use)            │
│                                                           │
│  NOTE: Each consumer group maintains its own offset.      │
│  ai-team's consumer group reset does NOT affect           │
│  payments-team's consumer group.                          │
└───────────────────────────────────────────────────────────┘
```

---

## 7. Topic Configuration (Kafka Broker Settings)

```properties
# forge.jobs.critical
num.partitions=12
replication.factor=3
min.insync.replicas=2
retention.ms=172800000          # 48 hours
retention.bytes=-1              # No size limit
compression.type=lz4
max.message.bytes=10485760      # 10MB max message size
unclean.leader.election.enable=false  # Never elect an out-of-sync leader
cleanup.policy=delete

# forge.events.audit (immutable)
num.partitions=6
replication.factor=3
min.insync.replicas=2
retention.ms=-1                 # Infinite retention
cleanup.policy=compact,delete   # Keep last event per key, delete old segments
```

---

## 8. Producer Configuration (Outbox Relay)

```java
@Configuration
public class KafkaProducerConfig {
    
    @Bean
    public ProducerFactory<String, byte[]> producerFactory() {
        Map<String, Object> config = new HashMap<>();
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        
        // Idempotent producer: exactly-once semantics within a single partition
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        
        // acks=all: wait for ALL in-sync replicas before acknowledging
        // This prevents message loss on broker failure
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        
        // Batching for throughput
        config.put(ProducerConfig.BATCH_SIZE_CONFIG, 16384);        // 16KB
        config.put(ProducerConfig.LINGER_MS_CONFIG, 5);             // Wait 5ms to batch
        config.put(ProducerConfig.BUFFER_MEMORY_CONFIG, 33554432);  // 32MB buffer
        
        // Compression
        config.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4");
        
        // Retry on transient failures (idempotent producer prevents duplicates)
        config.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);
        config.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);
        
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        
        return new DefaultKafkaProducerFactory<>(config);
    }
}
```

---

## 9. Consumer Configuration (Forge SDK)

```java
@Configuration
public class KafkaConsumerConfig {
    
    @Bean
    public ConsumerFactory<String, byte[]> consumerFactory(ForgeWorkerProperties props) {
        Map<String, Object> config = new HashMap<>();
        config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, props.getKafka().getBootstrapServers());
        config.put(ConsumerConfig.GROUP_ID_CONFIG, props.getKafka().getConsumerGroupId());
        
        // Manual offset commits: commit only after job reaches terminal state
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        
        // Start from earliest if no committed offset found
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        
        // Max records per poll — tune based on handler duration
        config.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, props.getKafka().getMaxPollRecords());
        
        // Max time between polls — MUST be > handler execution time
        // Kafka will remove the consumer from the group if this is exceeded
        config.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 600000);  // 10 minutes
        
        // Session timeout — consumer declared dead if no heartbeat
        config.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, 30000);     // 30 seconds
        config.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, 3000);   // 3 seconds
        
        // Fetch settings
        config.put(ConsumerConfig.FETCH_MIN_BYTES_CONFIG, 1);
        config.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, props.getKafka().getFetchMaxWaitMs());
        
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        
        return new DefaultKafkaConsumerFactory<>(config);
    }
}
```

---

## 10. Offset Management Strategy

```
Kafka Message Lifecycle:
                                                         
  Kafka Partition:  [msg1][msg2][msg3][msg4][msg5]
                      ↑                              
                   Last committed offset = msg1      
                                                    
  Consumer receives msg2                             
  Handler executing msg2...                          
  Handler COMPLETES                                  
  Forge SDK calls consumer.commitSync() → offset advances to msg2
                                                    
  Consumer receives msg3                             
  Handler executing msg3...                          
  Worker CRASHES                                     
  ↓                                                 
  Kafka sees no heartbeat → removes consumer         
  Rebalance occurs → msg3 is re-delivered to another worker
  Another worker executes msg3                       
  Idempotency key prevents duplicate business effect  
```

**Key principle**: Kafka offset is committed AFTER job status is persisted to PostgreSQL. This ensures at-least-once delivery: a job may execute multiple times but never be silently skipped.

---

## 11. Retry Queue Design

The Retry Engine does NOT store jobs on a delay in Kafka. Kafka does not support message-level delay natively. Instead:

```
┌───────────────────────────────────────────────────────────┐
│              RETRY DELAY IMPLEMENTATION                    │
│                                                           │
│  1. Job fails → status = FAILED in PostgreSQL             │
│  2. Retry Engine computes nextAttemptAt using             │
│     exponential backoff formula                           │
│  3. Retry Engine stores nextAttemptAt in DB               │
│  4. Scheduler polls DB every 10s for:                     │
│     SELECT * FROM jobs                                    │
│     WHERE status = 'RETRYING'                             │
│       AND next_attempt_at <= NOW()                        │
│  5. Scheduler publishes to forge.jobs.retry Kafka topic   │
│  6. Retry consumer re-publishes to correct priority topic │
└───────────────────────────────────────────────────────────┘
```

This avoids Kafka delay complexity while keeping retry logic centralized and observable.

---

## 12. Schema Evolution

All Kafka messages include a `schemaVersion` field. The Forge SDK includes a schema registry client:

```java
public class ForgeSchemaRegistry {
    
    // All schemas are versioned and backward-compatible by default
    // New optional fields can be added in minor versions
    // Field type changes or removals require a major version bump
    // Old consumers can safely ignore unknown fields (Jackson's DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES = false)
    
    public <T> T deserialize(byte[] data, Class<T> targetType, int expectedVersion) {
        JsonNode node = objectMapper.readTree(data);
        int actualVersion = node.get("schemaVersion").asInt();
        
        if (actualVersion > expectedVersion) {
            log.warn("Received newer schema version {} (expected {}). Proceeding with best-effort deserialization.", 
                actualVersion, expectedVersion);
        }
        
        return objectMapper.treeToValue(node, targetType);
    }
}
```

---

## 13. Dead Letter Queue Processing

```
DLQ Consumer (human-triggered or automated):

┌─────────────────────────────────────────────────────────┐
│  forge.jobs.dlq.high (Kafka topic)                      │
│                                                         │
│  DLQ Processor options:                                 │
│  1. Inspect — read job details, error, full history     │
│  2. Replay — re-publish to original priority topic      │
│     (resets attempt count)                              │
│  3. Discard — mark job as DEAD_DISCARDED                │
│  4. Alert — send notification to owning team            │
└─────────────────────────────────────────────────────────┘

API endpoints for DLQ management:
POST /v1/dlq/{jobId}/replay    — Reset attempt count, re-queue
POST /v1/dlq/{jobId}/discard   — Mark permanently dead
GET  /v1/dlq?namespace=ai-team — List DLQ entries for namespace
```

---

## 14. Failure Scenarios

| Scenario | Behavior |
|----------|----------|
| Kafka broker leader election | Producer retries with idempotent config; no message loss |
| Consumer group rebalance | In-flight messages may be re-delivered (idempotency handles duplicates) |
| Topic partition count increase | Requires partition key hash rebalance — do not change without coordination |
| Message too large | Rejected by producer with `RecordTooLargeException`; job marked FAILED with error |
| Consumer lag spike | Horizontal scale out via KEDA reduces lag; CRITICAL priority is unaffected (separate topic) |
| DLQ topic full | Alert fired; operator must manually process or discard DLQ entries |

---

*Next: [Chapter 6 — Scheduling Engine](./RFC-0001-ch06-scheduling.md)*
