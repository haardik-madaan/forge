# RFC-0001 — Chapter 6: Scheduling Engine

**Status:** DRAFT  
**Chapter:** 06 of 16  
**Previous:** [Kafka Event Architecture](./RFC-0001-ch05-kafka-events.md)  
**Next:** [Retry & DLQ Engine](./RFC-0001-ch07-retry-dlq.md)

---

## 1. Purpose

This chapter defines the Forge Scheduling Engine — the component that enables teams to schedule jobs at future times (delayed execution) or on recurring schedules (cron expressions). This is the equivalent of a distributed `ScheduledExecutorService`.

---

## 2. Problem Statement

Background job platforms without scheduling force teams to maintain their own cron infrastructure (e.g., Kubernetes CronJobs that call APIs, or Quartz embedded in application servers). This causes:

- No centralized visibility of what schedules exist across the organization
- No retry if the scheduled job fails
- No rate limiting — a midnight batch job can overwhelm the system
- No observability — when did the cron last run? Did it succeed?
- Race conditions when multiple application replicas each trigger the same cron

---

## 3. Design Goals

| Goal | Metric |
|------|--------|
| Schedule accuracy | Fire within ±1 second of scheduled time |
| No duplicate fires | Exactly-once schedule firing via distributed leader election |
| Missed execution handling | Configurable: SKIP, FIRE_ONCE, BACKFILL |
| Max concurrent instances | Prevent stacking: limit instances of same scheduled job running simultaneously |
| Cron expression support | Standard Unix cron + seconds precision (6-field) |
| Delayed execution | One-shot job with `scheduledAt` in the future |

---

## 4. Design Decisions

### Decision 1: Leader Election for Schedule Firing

**Why:** If three Scheduler Service pods are running, all three will poll for due schedules simultaneously. Without leader election, each pod fires the same schedule three times.

**Solution:** Use Redis distributed lock with `SET NX PX` (set if not exists with expiry). Only one pod holds the leader lock at any time. The leader polls for due schedules; followers standby and acquire leadership if the leader fails.

```java
// Leader election using Redis
String leaderKey = "forge:scheduler:leader";
String podId = System.getenv("POD_NAME");
long leaseDurationMs = 30000; // 30 seconds

boolean isLeader = redis.set(leaderKey, podId, 
    SetArgs.Builder.nx().px(leaseDurationMs));

if (isLeader) {
    // Refresh lease every 10 seconds while leader
    schedulerExecutor.scheduleAtFixedRate(this::refreshLeaderLease, 10, 10, SECONDS);
    schedulerExecutor.scheduleAtFixedRate(this::pollDueSchedules, 0, 1, SECONDS);
}
```

### Decision 2: PostgreSQL as Schedule Store (Not Kafka)

**Why:** Schedules are stateful entities that must survive restarts. Kafka is not a database. PostgreSQL's `next_fire_at` column can be efficiently indexed and queried.

**Trade-off:** Polling PostgreSQL every second introduces load. Mitigated by keeping the query lightweight: `SELECT id, next_fire_at FROM schedules WHERE enabled=true AND next_fire_at <= NOW() LIMIT 100`.

### Decision 3: Separate `scheduled` Jobs from Cron Schedules

**Why:** Two distinct use cases:
1. **One-shot delayed job**: A job submitted with `scheduledAt=T+5min`. This is a regular job that just happens to be deferred.
2. **Recurring schedule**: A template that produces a new job instance every execution.

These have different lifecycle semantics and should be stored in different tables.

---

## 5. Schedule Types

### 5.1 One-Shot Delayed Execution

```java
// Submit a job to run 1 hour from now
JobSubmitRequest request = JobSubmitRequest.builder()
    .type("REPORT_GENERATE")
    .namespace("reports-team")
    .payload(reportParams)
    .scheduledAt(Instant.now().plus(Duration.ofHours(1)))
    .build();

forgeClient.submit(request);
```

**Lifecycle**: Job is created in `SCHEDULED` state → Scheduler detects `scheduledAt <= NOW()` → transitions to `PENDING` → Outbox Relay publishes to Kafka → normal execution flow.

### 5.2 Recurring Cron Schedule

```json
// POST /v1/schedules
{
  "name": "daily-invoice-generation",
  "namespace": "payments-team",
  "jobType": "INVOICE_BATCH_GENERATE",
  "priority": "HIGH",
  "jobPayload": {
    "date": "{{TODAY}}"
  },
  "scheduleType": "CRON",
  "cronExpression": "0 30 23 * * ?",   // 11:30 PM UTC daily
  "timezone": "UTC",
  "enabled": true,
  "maxConcurrentInstances": 1,
  "missedExecutionPolicy": "FIRE_ONCE"
}
```

---

## 6. Cron Expression Support

Forge supports 6-field cron expressions (with seconds):

```
┌──────────── seconds (0-59)
│ ┌────────── minutes (0-59)
│ │ ┌──────── hours (0-23)
│ │ │ ┌────── day of month (1-31)
│ │ │ │ ┌──── month (1-12 or JAN-DEC)
│ │ │ │ │ ┌── day of week (0-7 or SUN-SAT)
│ │ │ │ │ │
0 30 23 * * ?     → Every day at 23:30:00 UTC
0 */15 * * * ?    → Every 15 minutes
0 0 9 ? * MON-FRI → Every weekday at 09:00:00

Supported special characters:
* (all values), ? (no specific value), - (range), , (list), / (step)
L (last), W (weekday nearest to day), # (nth weekday of month)
```

Implementation uses **Quartz CronExpression** parser for expression evaluation, but the scheduling engine itself is custom (no Quartz runtime).

---

## 7. Scheduler Service Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                    SCHEDULER SERVICE                             │
│                                                                  │
│  ┌──────────────────────────────────────────────────────────┐   │
│  │             LeaderElectionManager                        │   │
│  │  • Holds Redis lock for 30s                              │   │
│  │  • Refreshes every 10s                                   │   │
│  │  • Releases on shutdown                                  │   │
│  └──────────────────────────────────────────────────────────┘   │
│                          │ isLeader                             │
│                          ▼                                      │
│  ┌──────────────────────────────────────────────────────────┐   │
│  │               SchedulePoller (runs every 1s)             │   │
│  │                                                          │   │
│  │  1. SELECT * FROM schedules                              │   │
│  │     WHERE enabled=true                                   │   │
│  │     AND next_fire_at <= NOW()                            │   │
│  │     LIMIT 100                                            │   │
│  │                                                          │   │
│  │  2. For each due schedule:                               │   │
│  │     a. Create Job (PENDING status)                       │   │
│  │     b. Insert outbox record                              │   │
│  │     c. Update next_fire_at = computeNext(cronExpr)       │   │
│  │     d. Update last_fired_at = NOW()                      │   │
│  │     (All in single DB transaction)                       │   │
│  └──────────────────────────────────────────────────────────┘   │
│                                                                  │
│  ┌──────────────────────────────────────────────────────────┐   │
│  │           DelayedJobPoller (runs every 1s)               │   │
│  │                                                          │   │
│  │  SELECT * FROM jobs                                      │   │
│  │  WHERE status = 'SCHEDULED'                              │   │
│  │  AND scheduled_at <= NOW()                               │   │
│  │  LIMIT 500                                               │   │
│  │                                                          │   │
│  │  → Transition each to PENDING                           │   │
│  │  → Insert outbox records                                 │   │
│  └──────────────────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────────┘
```

---

## 8. Missed Execution Policies

When the Scheduler Service restarts or the leader changes, schedules that were due during the downtime are "missed". Forge supports three policies:

| Policy | Behavior | Use Case |
|--------|----------|----------|
| `SKIP` | Ignore missed executions, fire only at next scheduled time | Daily ETL jobs where old data is irrelevant |
| `FIRE_ONCE` | Fire exactly once regardless of how many executions were missed | "Run it once, we don't need to backfill" |
| `BACKFILL` | Fire once for each missed execution | Financial reconciliation where each period must be processed |

```java
public class MissedExecutionHandler {
    
    public List<Instant> computeMissedFireTimes(Schedule schedule) {
        Instant lastFiredAt = schedule.getLastFiredAt();
        Instant now = Instant.now();
        CronExpression cron = CronExpression.parse(schedule.getCronExpression());
        
        return switch (schedule.getMissedExecutionPolicy()) {
            case SKIP -> List.of();  // Don't fire for missed slots
            
            case FIRE_ONCE -> List.of(now);  // Fire once right now
            
            case BACKFILL -> {
                List<Instant> missedTimes = new ArrayList<>();
                Instant next = cron.nextTimeAfter(lastFiredAt);
                while (next.isBefore(now)) {
                    missedTimes.add(next);
                    next = cron.nextTimeAfter(next);
                }
                // Cap at 100 backfill jobs to prevent runaway
                yield missedTimes.stream().limit(100).toList();
            }
        };
    }
}
```

---

## 9. Max Concurrent Instances

Prevents "stacking" — the situation where a slow schedule execution causes multiple instances to pile up:

```java
// Before firing a scheduled job
public boolean canFire(Schedule schedule) {
    if (schedule.getMaxConcurrentInstances() <= 0) {
        return true;  // No limit
    }
    
    int activeInstances = jobRepository.countByScheduleIdAndStatusIn(
        schedule.getId(), 
        Set.of(JobStatus.QUEUED, JobStatus.RUNNING, JobStatus.RETRYING)
    );
    
    if (activeInstances >= schedule.getMaxConcurrentInstances()) {
        log.warn("Schedule {} skipped: {} active instances (max={})", 
            schedule.getName(), activeInstances, schedule.getMaxConcurrentInstances());
        
        meterRegistry.counter("forge.schedule.skipped", 
            "schedule", schedule.getName(),
            "reason", "max_concurrent_exceeded").increment();
        
        return false;
    }
    
    return true;
}
```

---

## 10. Dynamic Payload Templates

Scheduled jobs often need dynamic values in their payload (e.g., today's date, current month):

```java
public class PayloadTemplateEngine {
    
    private static final Map<String, Supplier<String>> BUILT_IN_VARS = Map.of(
        "TODAY",         () -> LocalDate.now(ZoneOffset.UTC).toString(),
        "YESTERDAY",     () -> LocalDate.now(ZoneOffset.UTC).minusDays(1).toString(),
        "CURRENT_MONTH", () -> YearMonth.now(ZoneOffset.UTC).toString(),
        "UNIX_TIMESTAMP", () -> String.valueOf(Instant.now().getEpochSecond()),
        "FIRE_TIME",     () -> Instant.now().toString()
    );
    
    /**
     * Replace {{VARIABLE}} placeholders in schedule payload template.
     * Example: {"date": "{{TODAY}}"} → {"date": "2026-07-11"}
     */
    public JsonNode render(JsonNode template) {
        String json = template.toString();
        for (Map.Entry<String, Supplier<String>> entry : BUILT_IN_VARS.entrySet()) {
            json = json.replace("{{" + entry.getKey() + "}}", entry.getValue().get());
        }
        return objectMapper.readTree(json);
    }
}
```

---

## 11. Schedule API Contracts

```
# Create a recurring schedule
POST /v1/schedules
Content-Type: application/json
{
  "name": "daily-invoice-generation",
  "namespace": "payments-team",
  "jobType": "INVOICE_BATCH_GENERATE",
  "priority": "HIGH",
  "jobPayload": {"date": "{{TODAY}}"},
  "scheduleType": "CRON",
  "cronExpression": "0 30 23 * * ?",
  "timezone": "UTC",
  "maxConcurrentInstances": 1,
  "missedExecutionPolicy": "FIRE_ONCE"
}

Response: 201 Created
{
  "scheduleId": "sch-abc123",
  "nextFireAt": "2026-07-11T23:30:00Z"
}

---

# List schedules for namespace
GET /v1/schedules?namespace=payments-team&enabled=true&page=0&size=20

---

# Get schedule history (last N job executions)
GET /v1/schedules/{scheduleId}/history?limit=50

---

# Pause a schedule
PUT /v1/schedules/{scheduleId}/pause

---

# Resume a schedule  
PUT /v1/schedules/{scheduleId}/resume

---

# Trigger immediately (regardless of cron)
POST /v1/schedules/{scheduleId}/trigger

---

# Update cron expression
PATCH /v1/schedules/{scheduleId}
{"cronExpression": "0 0 8 * * MON-FRI"}

---

# Delete schedule
DELETE /v1/schedules/{scheduleId}
```

---

## 12. Database Schema

```sql
CREATE TABLE schedules (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    namespace_id    VARCHAR(100) NOT NULL REFERENCES namespaces(id),
    name            VARCHAR(255) NOT NULL,
    job_type        VARCHAR(255) NOT NULL,
    job_payload     JSONB NOT NULL,
    priority        VARCHAR(20) NOT NULL DEFAULT 'NORMAL',
    schedule_type   VARCHAR(20) NOT NULL,               -- CRON, FIXED_DELAY
    cron_expression VARCHAR(100),
    timezone        VARCHAR(100) NOT NULL DEFAULT 'UTC',
    fixed_delay_seconds BIGINT,
    enabled         BOOLEAN NOT NULL DEFAULT true,
    last_fired_at   TIMESTAMPTZ,
    next_fire_at    TIMESTAMPTZ,
    missed_execution_policy VARCHAR(20) NOT NULL DEFAULT 'SKIP',
    max_concurrent_instances INT NOT NULL DEFAULT 1,
    tags            JSONB,
    created_by      VARCHAR(255) NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    
    UNIQUE (namespace_id, name)
);

-- Efficient polling query index
CREATE INDEX idx_schedules_next_fire 
ON schedules (next_fire_at) 
WHERE enabled = true;
```

---

## 13. Sequence Diagram: Cron Schedule Firing

```
Scheduler         Redis            PostgreSQL       Outbox Relay      Kafka
    │                │                  │                  │             │
    │──SET leader────►                  │                  │             │
    │   NX PX=30000  │                  │                  │             │
    │◄──OK (leader)──│                  │                  │             │
    │                │                  │                  │             │
    │──poll─────────────────────────────►                  │             │
    │  (every 1s)    │                  │                  │             │
    │◄──[schedule1, schedule2]          │                  │             │
    │                │                  │                  │             │
    │──BEGIN TX────────────────────────►                  │             │
    │──INSERT job1─────────────────────►                  │             │
    │──INSERT outbox1──────────────────►                  │             │
    │──UPDATE next_fire_at─────────────►                  │             │
    │──COMMIT──────────────────────────►                  │             │
    │                │                  │                  │             │
    │                │                  │◄──poll outbox────│             │
    │                │                  │──outbox1─────────►             │
    │                │                  │                  │──publish──►│
    │                │                  │──mark sent───────►             │
    │                │                  │                  │             │
    │──refresh leader►                  │                  │             │
    │   lease (10s)  │                  │                  │             │
```

---

## 14. Failure Scenarios

| Scenario | Behavior |
|----------|----------|
| Leader pod crashes mid-schedule | Redis lease expires within 30s; follower becomes leader and continues polling |
| `next_fire_at` computation fails | Schedule entry marked `enabled=false` with error logged; alert fired |
| Schedule fires but DB write fails | Transaction rolls back; `next_fire_at` unchanged; will retry on next poll |
| Kafka unavailable when schedule fires | Job persisted + outbox created; Outbox Relay retries publication |
| Daylight Saving Time transition | All schedule times stored in UTC; DST transitions are transparent |
| Cron expression in wrong timezone | Timezone is stored with the schedule; conversion applied before comparison |

---

*Next: [Chapter 7 — Retry & Dead Letter Queue Engine](./RFC-0001-ch07-retry-dlq.md)*
