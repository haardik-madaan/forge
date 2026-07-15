# RFC-0001 — Chapter 3: Job Lifecycle & State Machine

**Status:** DRAFT  
**Chapter:** 03 of 16  
**Previous:** [Domain Model](./RFC-0001-ch02-domain-model.md)  
**Next:** [Worker Model & SDK](./RFC-0001-ch04-worker-sdk.md)

---

## 1. Purpose

This chapter defines the complete lifecycle of a Job in Forge — every state it can be in, every transition that is legal, the events produced at each transition, and the components responsible for each state change. This is the canonical reference for job state management.

---

## 2. Problem Statement

Without a formal state machine:
- Multiple components can race to transition the same job
- Invalid state transitions go undetected (e.g., a COMPLETED job being retried)
- Edge cases like worker crashes leave jobs in phantom states forever
- Recovery logic becomes ad hoc and inconsistent

A formally defined state machine enforces correctness at the domain layer and makes recovery logic deterministic.

---

## 3. Job States

| State | Description | Terminal? |
|-------|-------------|-----------|
| `PENDING` | Job submitted, persisted, waiting for Kafka dispatch | No |
| `SCHEDULED` | Job has a future `scheduledAt` time — not yet eligible for dispatch | No |
| `QUEUED` | Published to Kafka, waiting for a worker to pick it up | No |
| `RUNNING` | A worker has acquired the lease and is actively executing | No |
| `COMPLETED` | Handler returned successfully | **Yes** |
| `FAILED` | Handler threw an exception on the current attempt; may retry | No |
| `RETRYING` | Retry engine has scheduled the next attempt | No |
| `DEAD` | All retry attempts exhausted; moved to DLQ | **Yes** |
| `CANCELLED` | Explicitly cancelled via API before completion | **Yes** |
| `PAUSED` | Execution suspended by operator; will resume on command | No |
| `EXPIRED` | TTL exceeded before the job could be completed | **Yes** |
| `TIMED_OUT` | Worker heartbeat ceased while job was RUNNING; lease reclaimed | No |

---

## 4. State Transition Diagram

```
                         ┌─────────┐
          scheduledAt    │         │   scheduledAt
          is in future   │SCHEDULED│   reached
                    ─────►         ├──────────────────────────────┐
                    │    └─────────┘                              │
                    │                                             │
    ┌───────────────┴──────────────────────────────────────────┐  │
    │                         PENDING                          │  │
    │   (job persisted to DB, outbox record created)           │  │
    └───────────────────────────────┬──────────────────────────┘  │
                                    │                             │
                                    │ Outbox Relay publishes      │
                                    │ to Kafka                    ◄┘
                                    ▼
                         ┌──────────────────┐
                         │      QUEUED      │
                         │ (in Kafka topic) │
                         └────────┬─────────┘
                                  │
                    ┌─────────────┤ cancel()
                    │             │
                    ▼             │ Worker picks up, acquires
             ┌──────────┐        │ Redis lease
             │CANCELLED │        ▼
             │(terminal)│   ┌─────────┐
             └──────────┘   │ RUNNING │◄────────────────────────┐
                    ▲        └────┬────┘                         │
                    │             │                              │
                    │  cancel()   ├─── heartbeat stops ─────────►│
                    │             │    Heartbeat Monitor        │TIMED_OUT
                    │             │    reclaims lease           │
                    │             │                              │
                    │             │ execute() returns OK         │
                    │             ▼                              │
                    │        ┌──────────┐                        │
                    │        │COMPLETED │        ┌───────────────┘
                    │        │(terminal)│        │
                    │        └──────────┘        │ Retry Engine re-queues
                    │                            │
                    │        execute() throws    │ attemptCount < maxAttempts
                    │             │              │
                    │             ▼              │
                    │         ┌────────┐         │
                    │         │ FAILED ├─────────┘
                    │         └───┬────┘
                    │             │
                    │             │ attemptCount >= maxAttempts
                    │             ▼
                    │        ┌─────────┐
                    │        │  DEAD   │ ──► DLQ Kafka Topic
                    │        │(terminal)│
                    │        └─────────┘
                    │
          ┌─────────┤ pause()
          │         │
          ▼    ┌────┴────┐
       ┌──────►│ PAUSED  │
       │       └─────────┘
       │       resume()
       └───────────────────────────────────────────────────────┐
                                                               │
                                                               ▼
                                                          ┌─────────┐
                                                          │ QUEUED  │
                                                          └─────────┘

                         Any non-terminal state + TTL exceeded
                                        │
                                        ▼
                                  ┌──────────┐
                                  │ EXPIRED  │
                                  │(terminal)│
                                  └──────────┘
```

---

## 5. State Transition Table

| From State | Trigger | To State | Actor | Event Published |
|------------|---------|----------|-------|----------------|
| (none) | `submitJob()` called, `scheduledAt` = null | `PENDING` | Forge API | `JobSubmittedEvent` |
| (none) | `submitJob()` called, `scheduledAt` in future | `SCHEDULED` | Forge API | `JobSubmittedEvent` |
| `SCHEDULED` | `scheduledAt` time reached | `PENDING` | Scheduler Service | `JobDispatchedEvent` |
| `PENDING` | Outbox Relay publishes to Kafka | `QUEUED` | Outbox Relay | `JobQueuedEvent` |
| `QUEUED` | Worker acquires Redis lease | `RUNNING` | Forge SDK | `JobStartedEvent` |
| `RUNNING` | `execute()` returns normally | `COMPLETED` | Forge SDK | `JobCompletedEvent` |
| `RUNNING` | `execute()` throws `JobExecutionException` | `FAILED` | Forge SDK | `JobFailedEvent` |
| `RUNNING` | Heartbeat timeout detected | `TIMED_OUT` | Heartbeat Monitor | `JobTimedOutEvent` |
| `FAILED` | `canRetry()` == true | `RETRYING` | Retry Engine | `JobRetryScheduledEvent` |
| `TIMED_OUT` | Recovery processing | `RETRYING` | Heartbeat Monitor | `JobRetryScheduledEvent` |
| `RETRYING` | Retry delay elapsed | `QUEUED` | Retry Engine | `JobQueuedEvent` |
| `FAILED` | `canRetry()` == false | `DEAD` | Retry Engine | `JobDeadEvent` |
| `PENDING` / `QUEUED` / `RUNNING` / `PAUSED` | `cancel()` API called | `CANCELLED` | Forge API | `JobCancelledEvent` |
| `RUNNING` / `QUEUED` | `pause()` API called | `PAUSED` | Forge API | `JobPausedEvent` |
| `PAUSED` | `resume()` API called | `QUEUED` | Forge API | `JobResumedEvent` |
| Any non-terminal | TTL exceeded | `EXPIRED` | TTL Sweeper | `JobExpiredEvent` |

---

## 6. State Machine Implementation

```java
/**
 * Domain-level state machine for Job lifecycle.
 * All transitions must go through this class — never update status directly.
 * Enforces invariants before allowing transition.
 */
@DomainService
public class JobStateMachine {
    
    private static final Map<JobStatus, Set<JobStatus>> LEGAL_TRANSITIONS = Map.of(
        JobStatus.PENDING,    Set.of(JobStatus.QUEUED, JobStatus.CANCELLED, JobStatus.EXPIRED),
        JobStatus.SCHEDULED,  Set.of(JobStatus.PENDING, JobStatus.CANCELLED, JobStatus.EXPIRED),
        JobStatus.QUEUED,     Set.of(JobStatus.RUNNING, JobStatus.CANCELLED, JobStatus.PAUSED, JobStatus.EXPIRED),
        JobStatus.RUNNING,    Set.of(JobStatus.COMPLETED, JobStatus.FAILED, JobStatus.TIMED_OUT, JobStatus.CANCELLED),
        JobStatus.FAILED,     Set.of(JobStatus.RETRYING, JobStatus.DEAD, JobStatus.CANCELLED),
        JobStatus.TIMED_OUT,  Set.of(JobStatus.RETRYING, JobStatus.DEAD, JobStatus.CANCELLED),
        JobStatus.RETRYING,   Set.of(JobStatus.QUEUED, JobStatus.CANCELLED, JobStatus.EXPIRED),
        JobStatus.PAUSED,     Set.of(JobStatus.QUEUED, JobStatus.CANCELLED),
        // Terminal states have no valid transitions
        JobStatus.COMPLETED,  Set.of(),
        JobStatus.DEAD,       Set.of(),
        JobStatus.CANCELLED,  Set.of(),
        JobStatus.EXPIRED,    Set.of()
    );
    
    public Job transition(Job job, JobStatus targetStatus, TransitionContext ctx) {
        Set<JobStatus> allowed = LEGAL_TRANSITIONS.get(job.getStatus());
        
        if (!allowed.contains(targetStatus)) {
            throw new IllegalJobStateTransitionException(
                "Cannot transition job %s from %s to %s"
                    .formatted(job.getId(), job.getStatus(), targetStatus)
            );
        }
        
        // Apply pre-transition validation
        validateTransitionPreconditions(job, targetStatus, ctx);
        
        // Apply the transition
        applyTransition(job, targetStatus, ctx);
        
        // Return enriched job
        return job;
    }
    
    private void validateTransitionPreconditions(Job job, JobStatus target, TransitionContext ctx) {
        switch (target) {
            case RUNNING -> {
                // Only one running attempt allowed at a time
                if (job.hasActiveAttempt()) {
                    throw new ConcurrentAttemptException(job.getId());
                }
            }
            case RETRYING -> {
                if (!job.canRetry()) {
                    throw new RetryExhaustedException(job.getId());
                }
            }
            case CANCELLED -> {
                // Cancellation is allowed from any non-terminal state
                // but requires the caller to have the correct permission
            }
        }
    }
}
```

---

## 7. TIMED_OUT Recovery Sequence

This is one of the most critical failure scenarios. When a worker dies while processing a job:

```
Worker     Redis Lease    Heartbeat Monitor    PostgreSQL    Retry Engine
  │             │                │                  │              │
  │──heartbeat──►               │                  │              │
  │             │               │                  │              │
  X (worker crashes)             │                  │              │
  │             │               │                  │              │
  │    TTL expires (default 60s) │                  │              │
  │             │               │                  │              │
  │             │◄──check lease─│                  │              │
  │             │──expired!──────►               │              │
  │             │               │──SELECT RUNNING jobs          │
  │             │               │   with stale heartbeat        │
  │             │               │──TIMED_OUT──────►              │
  │             │               │                  │              │
  │             │               │──publish to Retry─►─────────────►
  │             │               │                  │  re-evaluate │
  │             │               │                  │  canRetry()  │
  │             │               │                  │──QUEUED────►│
  │             │               │                  │  (re-published to Kafka)
```

**Key design detail**: The Heartbeat Monitor does NOT re-queue directly. It transitions the job to `TIMED_OUT` and emits an event. The Retry Engine handles the re-queuing decision, ensuring retry logic is consistent regardless of failure cause.

---

## 8. Cancellation Sequence

```
Forge API    PostgreSQL    Redis (Lease)    Kafka    Worker (Forge SDK)
    │              │              │            │              │
    │─cancel(id)──►              │            │              │
    │              │──SET status─►              │            │
    │              │  CANCELLED   │            │              │
    │              │──publish cancel signal──────►             │
    │◄─200 OK──────              │            │              │
    │                            │            │◄─CANCELLED signal─│
    │                            │            │ SDK checks cancellation flag │
    │                            │            │ before each progress report │
    │                            │            │──throw CancellationException│
    │                            │            │ SDK catches, marks CANCELLED│
    │                            │◄──release──│                    │
```

**Note:** If the job is in `QUEUED` state (not yet picked up by a worker), cancellation simply marks the DB record. The Forge SDK checks the job's cancellation flag before beginning execution and immediately aborts without calling the handler.

---

## 9. Idempotency Enforcement

```java
// Idempotency is enforced at the database level
CREATE UNIQUE INDEX idx_jobs_idempotency 
ON jobs (namespace_id, idempotency_key) 
WHERE idempotency_key IS NOT NULL;

// Application-level enforcement in SubmitJobUseCase
public JobSubmitResponse submit(JobSubmitRequest request) {
    if (request.getIdempotencyKey() != null) {
        Optional<Job> existing = jobRepository.findByIdempotencyKey(
            request.getNamespace(), request.getIdempotencyKey()
        );
        
        if (existing.isPresent()) {
            // Return the existing job as-is — idempotent response
            return JobSubmitResponse.fromExisting(existing.get());
        }
    }
    
    // Create new job
    Job job = createJob(request);
    jobRepository.save(job);
    outboxRepository.save(toOutboxRecord(job));
    
    return JobSubmitResponse.fromNew(job);
}
```

---

## 10. Job Context API (SDK Interface)

The `JobContext` is the primary interface between Forge SDK and the handler:

```java
public interface JobContext<T> {
    
    /** Unique job identifier */
    UUID getJobId();
    
    /** Namespace of the submitting team */
    String getNamespace();
    
    /** Current attempt number (1-based) */
    int getAttemptNumber();
    
    /** Maximum allowed attempts */
    int getMaxAttempts();
    
    /** Deserialized payload specific to handler type T */
    T getPayload();
    
    /** Tags submitted with the job */
    Map<String, String> getTags();
    
    /** Distributed tracing context propagated from the submitter */
    TraceContext getTraceContext();
    
    /** Report execution progress (0–100%) */
    void reportProgress(int percent, String message);
    
    /** 
     * Check if this job has been cancelled externally.
     * Handlers SHOULD call this periodically for long-running work.
     */
    boolean isCancellationRequested();
    
    /** 
     * Structured logger pre-configured with job context (jobId, namespace, attempt) 
     */
    StructuredLogger getLogger();
    
    /**
     * Store small amounts of intermediate state that survives retries.
     * Useful for checkpointing long-running operations.
     * Max 64KB.
     */
    void setCheckpoint(String key, Object value);
    Object getCheckpoint(String key);
    
    /**
     * Submit a child job as part of a job chain.
     * The child job will be attributed to the same correlation ID.
     */
    JobHandle submitChildJob(JobSubmitRequest childRequest);
}
```

---

## 11. Edge Cases

| Edge Case | Handling |
|-----------|----------|
| Handler completes but Kafka offset commit fails | SDK retries offset commit; if it permanently fails, the same message is redelivered. Idempotency key prevents duplicate handler execution. |
| Job cancelled while handler is mid-execution | SDK polls `isCancellationRequested()` periodically; handler is responsible for checking and throwing `CancellationException` |
| Two workers race to pick up same job | Redis `SET NX` (set if not exists) on lease key — only one wins; the loser backs off and the message is re-delivered on next poll |
| Handler throws unchecked exception (not `JobExecutionException`) | Forge SDK wraps all unhandled throwables, records the stack trace, and treats as a failed attempt |
| Worker runs out of heap during execution | JVM OOM → process dies → heartbeat stops → Heartbeat Monitor reclaims within TTL window |
| Database unavailable when marking COMPLETED | SDK buffers completion in local queue with retry, ensuring at-least-once status update |
| Payload too large | Validated at submission time against namespace quota; rejected with HTTP 413 |
| Clock skew between nodes | All timestamps use `Instant.now(Clock.systemUTC())`. Scheduler uses PostgreSQL server time, not application server time, for `next_fire_at` computation |

---

*Next: [Chapter 4 — Worker Model & SDK Design](./RFC-0001-ch04-worker-sdk.md)*
