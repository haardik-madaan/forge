# RFC-0001 — Chapter 7: Retry & Dead Letter Queue Engine

**Status:** DRAFT  
**Chapter:** 07 of 16  
**Previous:** [Scheduling Engine](./RFC-0001-ch06-scheduling.md)  
**Next:** [Worker Registry & Heartbeat](./RFC-0001-ch08-worker-registry.md)

---

## 1. Purpose

This chapter defines Forge's Retry Engine and Dead Letter Queue (DLQ) management system — the mechanism that ensures failed jobs are re-executed correctly, failures are observed, and permanently failed jobs are handled with visibility rather than silent loss.

Retry logic is one of the most critical infrastructure concerns and one of the most commonly implemented incorrectly.

---

## 2. Problem Statement

Without a centralized retry engine, teams implement their own retry logic which leads to:

- **Thundering herd**: All failures retry simultaneously, overloading downstream services
- **No backoff**: Fixed-delay retries hammer already-struggling systems
- **No jitter**: Synchronized retries from multiple workers arrive at the same time
- **Retry storms**: A Kafka consumer group reset causes mass re-execution without limit
- **Silent DLQ**: Jobs that exhaust retries disappear without alerting anyone
- **Retry for non-retryable errors**: Retrying a `ValidationException` wastes resources and delays alerting

---

## 3. Design Goals

| Goal | Description |
|------|-------------|
| Exponential backoff | Delay grows exponentially between attempts |
| Jitter | Random delay added to prevent synchronized retry storms |
| Per-job retry configuration | Each job type can override the default retry policy |
| Non-retryable classification | Handler can declare an exception as non-retryable → immediate DLQ |
| Retryable exception whitelist | Only listed exception classes trigger retry |
| DLQ visibility | All dead jobs visible in dashboard with full error history |
| DLQ reprocessing | Operators can replay dead jobs after fixing the root cause |
| Namespace-level defaults | Each namespace has a default retry policy |

---

## 4. Retry Policy

```java
/**
 * Configurable per namespace (default) or per job (override).
 * Applied by the Retry Engine, not by the handler.
 */
public record RetryPolicy(
    int maxAttempts,           // Default: 3
    Duration initialDelay,     // Default: 30s
    double backoffMultiplier,  // Default: 2.0
    Duration maxDelay,         // Default: 15 minutes
    boolean jitterEnabled,     // Default: true
    double jitterFactor,       // Default: 0.25 (25% of computed delay)
    Set<String> retryOn,       // Fully-qualified exception class names; empty = retry on all
    Set<String> noRetryOn      // Never retry these exceptions, regardless of retryable flag
) {}

/**
 * Backoff formula:
 * delay = min(initialDelay * (backoffMultiplier ^ attemptNumber), maxDelay)
 * 
 * With jitter:
 * jitter = delay * jitterFactor * random(-1, 1)
 * actualDelay = delay + jitter
 * 
 * Example with defaults (attempt 1-5):
 * Attempt 1: 30s + ~7s jitter  ≈ 23–37s
 * Attempt 2: 60s + ~15s jitter ≈ 45–75s
 * Attempt 3: 120s + ~30s jitter ≈ 90–150s (2 minutes)
 * Attempt 4: 240s + ~60s jitter ≈ 180–300s (3–5 minutes)
 * Attempt 5: 480s + ~120s jitter ≈ 6–10 minutes → maxAttempts → DLQ
 */
```

---

## 5. Retry Engine Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                      RETRY ENGINE                                │
│                                                                  │
│  ┌──────────────────────────────────────────────────────────┐   │
│  │               FailedJobPoller (every 5s)                 │   │
│  │                                                          │   │
│  │  SELECT j.*, n.default_retry_policy                      │   │
│  │  FROM jobs j                                             │   │
│  │  JOIN namespaces n ON j.namespace_id = n.id              │   │
│  │  WHERE j.status IN ('FAILED', 'TIMED_OUT')               │   │
│  │  LIMIT 500                                               │   │
│  │                                                          │   │
│  │  For each failed job:                                    │   │
│  │  1. Resolve effective retry policy                       │   │
│  │  2. Classify: retryable or non-retryable                 │   │
│  │  3. Check: attemptCount < maxAttempts                    │   │
│  │  4. Compute: nextAttemptAt with backoff + jitter         │   │
│  └──────────────────────────────────────────────────────────┘   │
│                          │                                      │
│            ┌─────────────┴──────────────┐                      │
│            ▼ retryable                  ▼ non-retryable         │
│  ┌──────────────────┐         ┌──────────────────────┐         │
│  │  RetryScheduler  │         │    DLQRouter          │         │
│  │                  │         │                        │         │
│  │  • UPDATE status │         │  • UPDATE status=DEAD  │         │
│  │    = RETRYING    │         │  • INSERT dlq_entries  │         │
│  │  • SET           │         │  • PUBLISH to DLQ      │         │
│  │    next_attempt  │         │    Kafka topic         │         │
│  │  • Alert if      │         │  • NOTIFY owner        │         │
│  │    attempt > 3   │         │    (email/Slack)       │         │
│  └──────────────────┘         └──────────────────────┘         │
└─────────────────────────────────────────────────────────────────┘
```

---

## 6. Retry Classification Logic

```java
@Service
public class RetryClassifier {
    
    public RetryDecision classify(Job job, JobFailureDetail failure, RetryPolicy policy) {
        
        // 1. Handler explicitly declared non-retryable
        if (failure.isExplicitlyNonRetryable()) {
            return RetryDecision.dead("Handler declared failure as non-retryable");
        }
        
        // 2. Exception class in noRetryOn list
        if (policy.noRetryOn().stream()
                .anyMatch(cls -> exceptionIsOrExtends(failure.getErrorClass(), cls))) {
            return RetryDecision.dead("Exception class in noRetryOn policy: " + failure.getErrorClass());
        }
        
        // 3. Max attempts exhausted
        if (job.getAttemptCount() >= policy.maxAttempts()) {
            return RetryDecision.dead("Max attempts (%d) exhausted".formatted(policy.maxAttempts()));
        }
        
        // 4. Exception class in retryOn whitelist (if whitelist is non-empty)
        if (!policy.retryOn().isEmpty()) {
            boolean isWhitelisted = policy.retryOn().stream()
                .anyMatch(cls -> exceptionIsOrExtends(failure.getErrorClass(), cls));
            if (!isWhitelisted) {
                return RetryDecision.dead("Exception not in retryOn whitelist: " + failure.getErrorClass());
            }
        }
        
        // 5. Eligible for retry
        Duration delay = computeBackoffDelay(job.getAttemptCount(), policy);
        Instant nextAttemptAt = Instant.now().plus(delay);
        
        return RetryDecision.retry(nextAttemptAt, delay);
    }
    
    private Duration computeBackoffDelay(int attemptNumber, RetryPolicy policy) {
        // delay = initialDelay * (multiplier ^ attempt)
        double delayMs = policy.initialDelay().toMillis() 
            * Math.pow(policy.backoffMultiplier(), attemptNumber);
        
        // Cap at maxDelay
        delayMs = Math.min(delayMs, policy.maxDelay().toMillis());
        
        // Apply jitter
        if (policy.jitterEnabled()) {
            double jitterRange = delayMs * policy.jitterFactor();
            double jitter = (Math.random() * 2 - 1) * jitterRange;  // [-jitterRange, +jitterRange]
            delayMs = Math.max(0, delayMs + jitter);
        }
        
        return Duration.ofMillis((long) delayMs);
    }
}
```

---

## 7. Retry Execution Flow

```
Retry Engine      PostgreSQL        Scheduler Service      Kafka      Worker
    │                  │                    │                  │          │
    │──poll FAILED─────►                   │                  │          │
    │◄──[job1: failed]─│                   │                  │          │
    │                  │                   │                  │          │
    │ classify(job1)   │                   │                  │          │
    │ → retryable      │                   │                  │          │
    │ → nextAttemptAt  │                   │                  │          │
    │   = NOW + 60s    │                   │                  │          │
    │                  │                   │                  │          │
    │──UPDATE──────────►                   │                  │          │
    │  status=RETRYING │                   │                  │          │
    │  next_attempt_at │                   │                  │          │
    │  attempt_count+1 │                   │                  │          │
    │                  │                   │                  │          │
    │                  │ (60s elapses)     │                  │          │
    │                  │                   │                  │          │
    │                  │◄──poll RETRYING───│                  │          │
    │                  │  WHERE next_att   │                  │          │
    │                  │  <= NOW()         │                  │          │
    │                  │──[job1]───────────►                  │          │
    │                  │                   │──BEGIN TX────────►          │
    │                  │                   │──INSERT outbox───►          │
    │                  │                   │──UPDATE QUEUED───►          │
    │                  │                   │──COMMIT──────────►          │
    │                  │                   │                  │          │
    │                  │                   │ Outbox Relay     │          │
    │                  │                   │──────────────────►publish   │
    │                  │                   │                  │──deliver─►
```

---

## 8. DLQ Entry Schema

```sql
CREATE TABLE dlq_entries (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    job_id          UUID NOT NULL REFERENCES jobs(id),
    namespace_id    VARCHAR(100) NOT NULL,
    job_type        VARCHAR(255) NOT NULL,
    priority        VARCHAR(20) NOT NULL,
    final_error_message     TEXT,
    final_error_class       VARCHAR(500),
    final_error_stack_trace TEXT,
    total_attempts  INT NOT NULL,
    first_attempt_at    TIMESTAMPTZ NOT NULL,
    last_attempt_at     TIMESTAMPTZ NOT NULL,
    dead_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    dlq_status      VARCHAR(20) NOT NULL DEFAULT 'PENDING',  -- PENDING, REPLAYED, DISCARDED
    replayed_job_id UUID,           -- If replayed, the new job ID
    replayed_at     TIMESTAMPTZ,
    replayed_by     VARCHAR(255),   -- User or system who triggered replay
    discard_reason  TEXT,
    metadata        JSONB           -- Original job tags, payload reference
);

CREATE INDEX idx_dlq_namespace ON dlq_entries (namespace_id, dead_at DESC);
CREATE INDEX idx_dlq_status ON dlq_entries (dlq_status, dead_at DESC);
```

---

## 9. DLQ Notification System

When a job is moved to the DLQ, Forge notifies the owning team:

```java
@Service
public class DlqNotificationService {
    
    public void notifyDead(Job deadJob, DlqEntry dlqEntry) {
        Namespace namespace = namespaceRepository.findById(deadJob.getNamespace()).orElseThrow();
        
        // 1. Publish to forge.events.job-lifecycle
        eventPublisher.publish(new JobDeadEvent(deadJob, dlqEntry));
        
        // 2. Alert via configured channels
        AlertPayload alert = AlertPayload.builder()
            .severity(deriveSeverity(deadJob.getPriority()))
            .summary("Job DEAD: %s".formatted(deadJob.getType()))
            .jobId(deadJob.getId())
            .namespace(deadJob.getNamespace())
            .totalAttempts(dlqEntry.getTotalAttempts())
            .lastError(dlqEntry.getFinalErrorMessage())
            .dashboardUrl("https://forge.internal/jobs/%s".formatted(deadJob.getId()))
            .build();
        
        notificationRouter.send(namespace.getContactEmail(), alert);
        
        // 3. Increment DLQ metric
        meterRegistry.counter("forge.dlq.entries",
            "namespace", deadJob.getNamespace(),
            "job_type", deadJob.getType(),
            "priority", deadJob.getPriority().name()
        ).increment();
        
        // 4. Trigger DLQ threshold alert if namespace has too many DLQ entries
        long dlqCount = dlqRepository.countByNamespaceAndStatus(
            deadJob.getNamespace(), DlqStatus.PENDING);
        if (dlqCount >= namespace.getDlqAlertThreshold()) {
            alertingService.fireHighDlqAlert(deadJob.getNamespace(), dlqCount);
        }
    }
}
```

---

## 10. DLQ Replay API

```
# List DLQ entries for a namespace
GET /v1/dlq?namespace=ai-team&status=PENDING&page=0&size=20
Response:
{
  "total": 47,
  "items": [
    {
      "dlqId": "dlq-abc123",
      "jobId": "550e8400...",
      "jobType": "AI_DOCUMENT_SUMMARY",
      "priority": "HIGH",
      "totalAttempts": 5,
      "lastError": "AI model unavailable",
      "deadAt": "2026-07-11T08:23:14Z"
    }
  ]
}

---

# Replay a single DLQ entry
POST /v1/dlq/{dlqId}/replay
{
  "resetAttemptCount": true,          // Start fresh from attempt 1
  "overridePriority": "CRITICAL",     // Optional: escalate priority for replay
  "overrideMaxAttempts": 10           // Optional: give more attempts
}
Response: 202 Accepted
{
  "newJobId": "660f9511...",
  "replayedFrom": "550e8400..."
}

---

# Bulk replay by filter
POST /v1/dlq/replay/bulk
{
  "namespace": "ai-team",
  "jobType": "AI_DOCUMENT_SUMMARY",
  "deadAfter": "2026-07-11T00:00:00Z",
  "deadBefore": "2026-07-11T23:59:59Z",
  "limit": 100
}

---

# Discard a DLQ entry
POST /v1/dlq/{dlqId}/discard
{
  "reason": "Root cause fixed; historical data no longer needed"
}
```

---

## 11. Retry Metrics

| Metric Name | Type | Labels | Description |
|-------------|------|--------|-------------|
| `forge.job.retry.total` | Counter | `namespace`, `job_type`, `attempt_number` | Total retry events |
| `forge.job.retry.delay_seconds` | Histogram | `namespace`, `job_type` | Actual retry delay applied |
| `forge.dlq.entries` | Counter | `namespace`, `job_type`, `priority` | Jobs moved to DLQ |
| `forge.dlq.replay.total` | Counter | `namespace`, `job_type` | DLQ replays triggered |
| `forge.dlq.size` | Gauge | `namespace` | Current pending DLQ entries |
| `forge.retry.backoff_exhausted` | Counter | `namespace`, `job_type` | Jobs that hit maxAttempts |

---

## 12. Edge Cases

| Edge Case | Handling |
|-----------|----------|
| Handler throws `OutOfMemoryError` | JVM crash → heartbeat stops → TIMED_OUT → Retry Engine re-evaluates |
| Same job appears in FAILED twice (race) | Retry Engine uses `SELECT ... FOR UPDATE SKIP LOCKED` to prevent double-processing |
| Retry delay exceeds job TTL | Job is expired rather than retried |
| DLQ table grows very large | TTL-based archival: DLQ entries older than 90 days are moved to cold storage (S3) |
| Handler succeeds on retry but duplicate side effects | Idempotency key or business-level deduplication in the handler |
| Network partition between Retry Engine and PostgreSQL | Retry Engine waits; jobs remain in FAILED state safely; no data loss |

---

## 13. Scaling the Retry Engine

The Retry Engine itself is a stateless service that polls PostgreSQL. Multiple replicas can run simultaneously because the DB query uses `SELECT ... FOR UPDATE SKIP LOCKED`:

```sql
SELECT *
FROM jobs
WHERE status IN ('FAILED', 'TIMED_OUT')
  AND updated_at <= NOW() - INTERVAL '5 seconds'  -- grace period
LIMIT 100
FOR UPDATE SKIP LOCKED;  -- Each replica claims a distinct set of rows
```

This allows horizontal scaling of the Retry Engine without any additional coordination.

---

*Next: [Chapter 8 — Worker Registry & Heartbeat System](./RFC-0001-ch08-worker-registry.md)*
