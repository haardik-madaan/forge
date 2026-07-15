# RFC-0001 — Chapter 2: Domain Model & Bounded Contexts

**Status:** DRAFT  
**Chapter:** 02 of 16  
**Previous:** [Architecture Overview](./RFC-0001-ch01-architecture-overview.md)  
**Next:** [Job Lifecycle](./RFC-0001-ch03-job-lifecycle.md)

---

## 1. Purpose

This chapter defines Forge's domain model using Domain-Driven Design principles. It identifies the core aggregates, value objects, bounded contexts, and the ubiquitous language that all engineers must use when building on or with Forge.

A consistent domain model prevents semantic drift — the situation where different teams use the same words to mean different things.

---

## 2. Bounded Contexts

Forge is internally divided into the following bounded contexts. Each context owns its own data model and exposes an explicit interface (API or events) to adjacent contexts.

```
┌────────────────────────────────────────────────────────────────────┐
│                        FORGE PLATFORM                               │
│                                                                      │
│  ┌──────────────────┐   ┌──────────────────┐   ┌────────────────┐  │
│  │  Job Management  │   │ Worker Registry  │   │  Scheduling    │  │
│  │  Context         │   │ Context          │   │  Context       │  │
│  │                  │   │                  │   │                │  │
│  │  • Job           │   │  • Worker        │   │  • Schedule    │  │
│  │  • JobAttempt    │   │  • WorkerLease   │   │  • CronJob     │  │
│  │  • JobPayload    │   │  • Heartbeat     │   │  • DelayedJob  │  │
│  │  • JobContext    │   │  • WorkerPool    │   │                │  │
│  │  • DLQEntry      │   │                  │   │                │  │
│  └──────────────────┘   └──────────────────┘   └────────────────┘  │
│                                                                      │
│  ┌──────────────────┐   ┌──────────────────┐   ┌────────────────┐  │
│  │  Namespace       │   │  Observability   │   │  Security &    │  │
│  │  Context         │   │  Context         │   │  Access        │  │
│  │                  │   │                  │   │  Context       │  │
│  │  • Namespace     │   │  • JobEvent      │   │                │  │
│  │  • Quota         │   │  • Metric        │   │  • ApiKey      │  │
│  │  • Team          │   │  • TraceSpan     │   │  • Principal   │  │
│  │  • RateLimit     │   │  • AuditLog      │   │  • Permission  │  │
│  └──────────────────┘   └──────────────────┘   └────────────────┘  │
└────────────────────────────────────────────────────────────────────┘
```

---

## 3. Ubiquitous Language

All engineers — product engineers using the SDK, platform engineers building Forge, and SREs operating it — must use these exact terms:

| Term | Definition |
|------|------------|
| **Job** | A single unit of asynchronous work submitted to Forge for execution |
| **Job Type** | A string identifier mapping to a specific `JobHandler` implementation (e.g., `EMAIL_SEND`, `INVOICE_GENERATE`) |
| **Job Payload** | The serialized input data required by the handler to execute the job |
| **Job Priority** | One of `CRITICAL`, `HIGH`, `NORMAL`, `LOW` — determines which Kafka topic the job routes to |
| **Job Status** | The current lifecycle state of a job (see Chapter 3) |
| **Job Attempt** | A single execution try of a job. One job may have many attempts. |
| **JobContext** | The runtime object injected into a `JobHandler.execute()` call containing job metadata, payload, and SDK utilities |
| **Namespace** | A logical isolation boundary for a team or service (e.g., `ai-team`, `payments`) |
| **Worker** | A deployed application that embeds the Forge SDK and implements one or more `JobHandler` interfaces |
| **Worker Pool** | A group of identical Worker replicas identified by a shared consumer group ID |
| **Worker Lease** | A distributed lock (Redis) that ensures only one worker processes a given job at a time |
| **Heartbeat** | A periodic signal from a running worker to Forge, indicating it is still alive and processing |
| **DLQ (Dead Letter Queue)** | A Kafka topic where jobs are routed after exhausting all retry attempts |
| **Outbox** | A database table that serves as a reliable buffer between PostgreSQL writes and Kafka publication |
| **Schedule** | A time-based trigger (cron expression or fixed delay) that produces a new Job |
| **Handler** | Business code that implements `JobHandler<T>` — the only code that consuming teams write |
| **Idempotency Key** | A client-provided string that prevents duplicate job execution if the same job is submitted multiple times |

---

## 4. Core Aggregates

### 4.1 Job Aggregate

The `Job` is the central aggregate of Forge. Everything in the platform either produces, tracks, or modifies a Job.

```java
/**
 * Aggregate root for a unit of asynchronous work.
 * All state transitions must go through this aggregate.
 */
public class Job {
    private UUID id;                    // Surrogate primary key
    private String idempotencyKey;      // Client-provided uniqueness key
    private String namespace;           // Team/service isolation boundary
    private String type;                // Maps to a JobHandler implementation
    private JobStatus status;           // Current lifecycle state
    private Priority priority;          // Routing tier
    private JsonNode payload;           // Handler input data (opaque to Forge)
    private int maxAttempts;            // Maximum retry count
    private int attemptCount;           // Current attempt number
    private String correlationId;       // Distributed tracing correlation
    private String parentJobId;         // For job chaining
    private Instant scheduledAt;        // For delayed execution (null = immediate)
    private Instant createdAt;
    private Instant updatedAt;
    private Instant expiresAt;          // TTL for job metadata cleanup
    private Map<String, String> tags;   // Arbitrary metadata for filtering/search
    private RetryPolicy retryPolicy;    // Override default retry configuration
    
    // Domain methods — state transitions
    public void markRunning(String workerId, String workerHost) { ... }
    public void markCompleted(Instant completedAt) { ... }
    public void markFailed(String errorMessage, String errorClass) { ... }
    public void markRetrying(Instant nextAttemptAt) { ... }
    public void markDead(String reason) { ... }
    public void cancel(String reason, String cancelledBy) { ... }
    public void pause() { ... }
    public void resume() { ... }
    
    // Business rules enforced by the aggregate
    public boolean canRetry() {
        return attemptCount < maxAttempts && status == JobStatus.FAILED;
    }
    
    public boolean isExpired() {
        return expiresAt != null && Instant.now().isAfter(expiresAt);
    }
}
```

### 4.2 JobAttempt Entity

Each execution attempt is a separate record. This preserves full history.

```java
public class JobAttempt {
    private UUID id;
    private UUID jobId;
    private int attemptNumber;
    private String workerId;
    private String workerHost;
    private AttemptStatus status;        // RUNNING, COMPLETED, FAILED, TIMED_OUT
    private Instant startedAt;
    private Instant completedAt;
    private Duration duration;
    private String errorMessage;
    private String errorClass;
    private String errorStackTrace;
    private JsonNode progressSnapshot;   // Last reported progress
}
```

### 4.3 Worker Entity (Registry Context)

```java
public class Worker {
    private String id;              // e.g., "ai-worker-7d9f2b-xyz"
    private String namespace;
    private String workerPool;      // Consumer group ID
    private String host;
    private int port;
    private WorkerStatus status;    // ONLINE, DEGRADED, OFFLINE
    private Set<String> handledJobTypes;  // Job types this worker can handle
    private Instant registeredAt;
    private Instant lastHeartbeatAt;
    private int activeJobCount;
    private Map<String, String> metadata; // k8s pod labels, version, etc.
}
```

### 4.4 Schedule Entity (Scheduling Context)

```java
public class Schedule {
    private UUID id;
    private String name;            // Human-readable identifier
    private String namespace;
    private String jobType;
    private JsonNode jobPayload;    // Template payload for scheduled jobs
    private Priority priority;
    private ScheduleType type;      // CRON or FIXED_DELAY
    private String cronExpression;  // null if FIXED_DELAY
    private Duration fixedDelay;    // null if CRON
    private boolean enabled;
    private Instant lastFiredAt;
    private Instant nextFireAt;     // Pre-computed by Scheduler Service
    private int missedExecutionPolicy; // SKIP, BACKFILL, FIRE_ONCE
    private int maxConcurrentInstances; // Prevent job stacking
}
```

### 4.5 Namespace Entity (Namespace Context)

```java
public class Namespace {
    private String id;          // e.g., "ai-team"
    private String displayName;
    private String ownerTeam;
    private String contactEmail;
    private NamespaceStatus status; // ACTIVE, SUSPENDED, ARCHIVED
    private Quota quota;
    private RetryPolicy defaultRetryPolicy;
    private Map<String, String> metadata;
    private Instant createdAt;
}

public class Quota {
    private int maxJobsPerMinute;
    private int maxConcurrentJobs;
    private int maxJobPayloadSizeBytes;
    private int maxRetentionDays;
    private int maxWorkerPools;
}
```

---

## 5. Value Objects

```java
// Immutable value object — equality by value, not identity
public record RetryPolicy(
    int maxAttempts,
    Duration initialDelay,
    double backoffMultiplier,
    Duration maxDelay,
    boolean jitterEnabled,
    Set<String> retryableExceptions   // Fully-qualified class names
) {
    public static RetryPolicy DEFAULT = new RetryPolicy(
        3, Duration.ofSeconds(30), 2.0, Duration.ofMinutes(15), true, Set.of()
    );
}

public record Priority(String name, int kafkaPartitionOffset) {
    public static Priority CRITICAL = new Priority("CRITICAL", 0);
    public static Priority HIGH     = new Priority("HIGH", 1);
    public static Priority NORMAL   = new Priority("NORMAL", 2);
    public static Priority LOW      = new Priority("LOW", 3);
}

public record JobProgress(
    int current,
    int total,
    String message,
    Instant reportedAt
) {}
```

---

## 6. Domain Events

Forge is event-driven internally. Every significant state change produces a domain event published to Kafka.

| Event | Trigger | Kafka Topic |
|-------|---------|-------------|
| `JobSubmittedEvent` | Job created | `forge.events.job-lifecycle` |
| `JobDispatchedEvent` | Outbox relay published to Kafka | `forge.events.job-lifecycle` |
| `JobStartedEvent` | Worker acquired lease and began execution | `forge.events.job-lifecycle` |
| `JobProgressEvent` | Worker called `context.reportProgress()` | `forge.events.job-lifecycle` |
| `JobCompletedEvent` | Handler returned successfully | `forge.events.job-lifecycle` |
| `JobFailedEvent` | Handler threw exception | `forge.events.job-lifecycle` |
| `JobRetryScheduledEvent` | Retry engine scheduled next attempt | `forge.events.job-lifecycle` |
| `JobDeadEvent` | Job exhausted all retries → DLQ | `forge.events.job-lifecycle` |
| `JobCancelledEvent` | Job cancelled via API | `forge.events.job-lifecycle` |
| `JobExpiredEvent` | Job TTL exceeded without completion | `forge.events.job-lifecycle` |
| `WorkerRegisteredEvent` | Worker registered with platform | `forge.events.worker-heartbeat` |
| `WorkerHeartbeatEvent` | Periodic worker liveness ping | `forge.events.worker-heartbeat` |
| `WorkerOfflineEvent` | Heartbeat Monitor declared worker dead | `forge.events.worker-heartbeat` |

---

## 7. ER Diagram (Conceptual)

```
┌─────────────────────┐         ┌─────────────────────┐
│        jobs         │         │     job_attempts     │
├─────────────────────┤         ├─────────────────────┤
│ id (PK, UUID)       │◄────────│ job_id (FK)         │
│ idempotency_key     │    1:N  │ attempt_number      │
│ namespace_id (FK)   │         │ worker_id (FK)      │
│ type                │         │ status              │
│ status              │         │ started_at          │
│ priority            │         │ completed_at        │
│ payload (JSONB)     │         │ error_message       │
│ max_attempts        │         │ error_class         │
│ attempt_count       │         │ error_stack_trace   │
│ correlation_id      │         │ progress_snapshot   │
│ parent_job_id (FK)  │         └─────────────────────┘
│ scheduled_at        │
│ created_at          │         ┌─────────────────────┐
│ updated_at          │         │     job_outbox       │
│ expires_at          │         ├─────────────────────┤
│ tags (JSONB)        │◄────────│ job_id (FK)         │
│ retry_policy (JSONB)│    1:1  │ topic               │
└────────┬────────────┘         │ partition_key       │
         │                      │ payload (JSONB)     │
         │ N:1                  │ published           │
         ▼                      │ published_at        │
┌─────────────────────┐         │ created_at          │
│     namespaces      │         └─────────────────────┘
├─────────────────────┤
│ id (PK, VARCHAR)    │         ┌─────────────────────┐
│ display_name        │         │      schedules      │
│ owner_team          │         ├─────────────────────┤
│ contact_email       │         │ id (PK, UUID)       │
│ status              │         │ namespace_id (FK)   │
│ quota (JSONB)       │         │ name                │
│ default_retry_policy│         │ job_type            │
│ created_at          │         │ job_payload (JSONB) │
└─────────────────────┘         │ priority            │
                                │ type (CRON/DELAY)   │
┌─────────────────────┐         │ cron_expression     │
│      workers        │         │ fixed_delay_seconds │
├─────────────────────┤         │ enabled             │
│ id (PK, VARCHAR)    │         │ last_fired_at       │
│ namespace_id (FK)   │         │ next_fire_at        │
│ worker_pool         │         │ max_concurrent      │
│ host                │         │ created_at          │
│ port                │         └─────────────────────┘
│ status              │
│ handled_job_types   │         ┌─────────────────────┐
│ registered_at       │         │   job_events        │
│ last_heartbeat_at   │         ├─────────────────────┤
│ active_job_count    │         │ id (PK, BIGINT)     │
│ metadata (JSONB)    │         │ job_id (FK)         │
└─────────────────────┘         │ event_type          │
                                │ payload (JSONB)     │
                                │ occurred_at         │
                                └─────────────────────┘
```

---

## 8. Domain Invariants

These are business rules that must always hold and be enforced at the domain layer:

| Invariant | Description |
|-----------|-------------|
| **Single Active Attempt** | At any given time, at most one `JobAttempt` for a given `Job` can be in `RUNNING` state |
| **Monotonic Attempt Count** | `attempt_count` only ever increases; it never decreases |
| **Terminal State Immutability** | A job in `COMPLETED`, `DEAD`, or `CANCELLED` cannot be transitioned to any other state |
| **Namespace Isolation** | A worker in namespace `A` cannot acquire a job from namespace `B` |
| **Idempotency** | Two submissions with the same `idempotency_key` in the same `namespace` must produce the same `jobId` |
| **Quota Enforcement** | A namespace cannot have more active jobs than its `maxConcurrentJobs` quota |
| **Payload Size Limit** | Job payload cannot exceed `maxJobPayloadSizeBytes` defined in namespace quota |
| **Expired Job Rejection** | A PENDING job past its `scheduledAt` + `expiryWindow` is rejected from execution |

---

## 9. Context Map (Integration Patterns)

```
┌──────────────────────────────────────────────────────────────────┐
│                                                                    │
│  Job Management Context                                            │
│  ────────────────────────────────────────────────────────────    │
│  ║ UPSTREAM ║  Namespace Context (ACL — enforces tenant rules)    │
│  ║ UPSTREAM ║  Security Context (ACL — enforces auth/authz)       │
│  ║ DOWNSTREAM ║ Observability Context (Published Language)         │
│  ║ PARTNERSHIP ║ Worker Registry Context (shared Worker entity)    │
│  ║ PARTNERSHIP ║ Scheduling Context (Schedule → Job)               │
│                                                                    │
│  Worker Registry Context                                           │
│  ────────────────────────────────────────────────────────────    │
│  ║ UPSTREAM ║ Job Management Context (polls jobs)                  │
│  ║ DOWNSTREAM ║ Observability Context (heartbeat events)           │
│                                                                    │
│  Scheduling Context                                                │
│  ────────────────────────────────────────────────────────────    │
│  ║ DOWNSTREAM ║ Job Management Context (creates Jobs)              │
│  ║ UPSTREAM ║ Namespace Context (inherits namespace quota)         │
│                                                                    │
└──────────────────────────────────────────────────────────────────┘
```

---

## 10. Package Structure (Hexagonal Architecture)

```
com.forge
├── api/                         # Inbound adapters (REST controllers)
│   ├── v1/
│   │   ├── JobController.java
│   │   ├── ScheduleController.java
│   │   ├── NamespaceController.java
│   │   └── WorkerController.java
│   └── dto/                     # API DTOs (not domain objects)
│
├── domain/                      # Pure domain — no framework dependencies
│   ├── job/
│   │   ├── Job.java             # Aggregate root
│   │   ├── JobAttempt.java      # Entity
│   │   ├── JobStatus.java       # Enum
│   │   ├── Priority.java        # Value Object
│   │   ├── RetryPolicy.java     # Value Object
│   │   └── JobRepository.java   # Port (interface)
│   ├── worker/
│   │   ├── Worker.java
│   │   ├── WorkerLease.java
│   │   └── WorkerRepository.java
│   ├── schedule/
│   │   ├── Schedule.java
│   │   └── ScheduleRepository.java
│   ├── namespace/
│   │   ├── Namespace.java
│   │   ├── Quota.java
│   │   └── NamespaceRepository.java
│   └── events/                  # Domain events (not Kafka events)
│       ├── JobSubmittedEvent.java
│       ├── JobCompletedEvent.java
│       └── ...
│
├── application/                 # Use cases / application services
│   ├── job/
│   │   ├── SubmitJobUseCase.java
│   │   ├── CancelJobUseCase.java
│   │   ├── QueryJobUseCase.java
│   │   └── RetryJobUseCase.java
│   ├── worker/
│   │   ├── RegisterWorkerUseCase.java
│   │   └── HeartbeatUseCase.java
│   └── schedule/
│       └── TriggerScheduleUseCase.java
│
├── infrastructure/              # Outbound adapters
│   ├── persistence/
│   │   ├── JobRepositoryImpl.java    # PostgreSQL
│   │   ├── JobJpaEntity.java
│   │   └── JobJpaRepository.java     # Spring Data JPA
│   ├── messaging/
│   │   ├── KafkaJobPublisher.java    # Kafka producer
│   │   ├── OutboxRelayJob.java       # Scheduled outbox processor
│   │   └── KafkaTopicConfig.java
│   ├── cache/
│   │   ├── RedisJobStatusCache.java
│   │   └── RedisWorkerLeaseStore.java
│   └── http/
│       └── ForgeWebSecurityConfig.java
│
└── sdk/                         # Forge SDK (packaged separately as a library)
    ├── ForgeWorker.java
    ├── JobHandler.java
    ├── JobContext.java
    ├── ForgeWorkerAutoConfiguration.java
    └── internal/
        ├── KafkaJobConsumer.java
        ├── JobExecutionEngine.java
        ├── HeartbeatReporter.java
        └── ProgressReporter.java
```

---

*Next: [Chapter 3 — Job Lifecycle & State Machine](./RFC-0001-ch03-job-lifecycle.md)*
