# RFC-0001 — Chapter 15: Failure Scenarios & Recovery

**Status:** DRAFT  
**Chapter:** 15 of 16  
**Previous:** [Testing Strategy](./RFC-0001-ch14-testing.md)  
**Next:** [Scaling Strategy & Future Improvements](./RFC-0001-ch16-scaling-future.md)

---

## 1. Purpose

This chapter is a comprehensive catalog of every failure scenario Forge must handle — component failures, network partitions, data corruption, operator errors, and cascading failures. For each scenario, it defines the detection mechanism, system behavior, recovery path, and invariants that must hold.

---

## 2. Failure Categories

```
┌────────────────────────────────────────────────────────┐
│               FAILURE TAXONOMY                          │
│                                                         │
│  Infrastructure Failures                                │
│    • Database unavailability or data loss               │
│    • Redis unavailability                               │
│    • Kafka broker failure                               │
│    • Network partition                                  │
│    • Kubernetes node failure                            │
│                                                         │
│  Application Failures                                   │
│    • Worker crash (OOM, SIGKILL, JVM bug)              │
│    • Handler exception (expected)                       │
│    • Handler hang (livelock, infinite loop)             │
│    • Worker slow (GC pause, resource exhaustion)        │
│                                                         │
│  Operator Errors                                        │
│    • Misconfigured retry policy (infinite retry storm)  │
│    • Wrong Kafka partition count                        │
│    • Schema migration failure                           │
│    • Accidental job cancellation                        │
│                                                         │
│  Platform Failures                                      │
│    • Outbox Relay crash                                 │
│    • Scheduler leader crash                             │
│    • Heartbeat Monitor crash                            │
│    • Retry Engine crash                                 │
└────────────────────────────────────────────────────────┘
```

---

## 3. Failure Scenario Catalog

### Scenario F-001: Worker Pod OOM Kill (Most Common)

**Trigger**: Kubernetes OOM-kills a worker pod during job execution  
**Detection**: Redis heartbeat key expires (within `leaseTtl` = 90s); Heartbeat Monitor detects stale heartbeat within next 10s scan cycle  
**Total detection time**: Up to 100 seconds  

**System Behavior**:
```
Worker (dead)     Redis          Heartbeat Monitor    Retry Engine
     X (OOM)         │                  │                  │
                     │                  │                  │
                TTL expires (90s)        │                  │
                     │                  │                  │
                     │◄──is alive?──────│                  │
                     │──no key found────►                  │
                     │                  │                  │
                     │                  │──query DB for ───►
                     │                  │  jobs of worker  │
                     │                  │──transition to ──►
                     │                  │  TIMED_OUT       │
                     │                  │                  │
                     │                  │──event───────────►
                     │                  │  (JobTimedOut)   │
                     │                  │                  │──re-evaluate
                     │                  │                  │  canRetry()
                     │                  │                  │──RETRYING/DEAD
```

**Invariant**: No job loss. Job will be re-executed (at-least-once) when retry delay elapses.  
**Risk**: Double execution if worker completed the job but couldn't call Forge API before dying. Mitigated by idempotency key or business-level deduplication.

---

### Scenario F-002: PostgreSQL Primary Failure

**Trigger**: PostgreSQL primary pod dies; Patroni/CloudnativePG promotes replica  
**Detection**: Connection timeout (5 seconds via Hikari `connectionTimeout`)  
**Recovery time**: 30–60 seconds for replica promotion  

**System Behavior**:
- Job submissions: return HTTP 503. Clients receive error and must retry.
- In-flight Kafka consumers: continue consuming. Status updates to DB will fail and be buffered.
- Outbox Relay: pauses (cannot query outbox table). Jobs safe in Kafka broker buffer.
- Scheduler: stops firing (cannot update `next_fire_at`). Missed executions handled by policy.

**After Recovery**:
- DB connections re-established from HikariCP pool
- Outbox Relay resumes and processes any accumulated outbox records
- Workers that buffered status updates flush them to DB

**Client-facing impact**: Up to 60s of job submission failures. Consumers and operators must monitor for HTTP 503 alerts.

---

### Scenario F-003: Redis Cluster Partial Failure

**Trigger**: One Redis Cluster shard becomes unavailable  
**Detection**: Lettuce client throws `RedisCommandExecutionException`  

**System Behavior**:
- Redis Cluster automatically reroutes to replica shard. Typically transparent.
- If keys hash to the failed shard: heartbeat updates fail (logged as WARN); lease acquisitions fail (logged as WARN)
- Workers detect Redis errors and fall back to **PostgreSQL advisory locks** for lease acquisition:

```java
public boolean acquireLeaseWithFallback(UUID jobId, String workerId, Duration leaseTtl) {
    try {
        return acquireLeaseRedis(jobId, workerId, leaseTtl);
    } catch (RedisException e) {
        log.warn("Redis lease unavailable, falling back to PostgreSQL advisory lock for job {}", jobId);
        meterRegistry.counter("forge.lease.redis_fallback").increment();
        return acquireLeasePostgresAdvisory(jobId, workerId);
    }
}

// PostgreSQL advisory lock (slower but correct)
private boolean acquireLeasePostgresAdvisory(UUID jobId, String workerId) {
    // pg_try_advisory_lock returns true if lock acquired, false if already locked
    return jdbcTemplate.queryForObject(
        "SELECT pg_try_advisory_lock(?::bigint)",
        Boolean.class,
        jobId.getLeastSignificantBits()  // Convert UUID to long for advisory lock
    );
}
```

**Degraded mode**: Workers can still process jobs using PostgreSQL advisory locks. Performance degrades but correctness is maintained.

---

### Scenario F-004: Kafka Broker Failure (Minority)

**Trigger**: One Kafka broker (of 3) crashes  
**Detection**: Kafka producer/consumer detects missing broker in metadata  
**Recovery**: Kafka automatically re-elects partition leaders for affected partitions  

**System Behavior**:
- Producers: retry with `retries=Integer.MAX_VALUE` and `acks=all`. No message loss.
- Consumers: rebalance triggers; temporary pause in consumption (30–60 seconds)
- `min.insync.replicas=2` ensures 1-broker failure is tolerable

**Invariant**: No job published in `QUEUED` state is lost. No committed offset is lost.

---

### Scenario F-005: Outbox Relay Crash

**Trigger**: Outbox Relay pod crashes mid-batch  
**Detection**: Kubernetes restarts pod (CrashLoopBackoff alerts at 3 restarts)  

**System Behavior**:
- Jobs are safely persisted in `job_outbox` table with `published=false`
- No jobs are lost
- After restart, Relay picks up from first unpublished record (FIFO ordering)
- If Relay was mid-publish when it crashed: some records may have been published to Kafka but not marked as published in DB. These will be re-published after restart.
- Kafka producer idempotency (`enable.idempotence=true`) prevents duplicate messages from reaching consumers

**Invariant**: At-least-once Kafka delivery. No job is permanently skipped.

---

### Scenario F-006: Scheduler Leader Crash

**Trigger**: The Scheduler Service pod holding the Redis leader lock crashes  
**Detection**: Redis leader lock TTL expires (30 seconds)  

**System Behavior**:
```
Scheduler Pod A (leader)    Redis              Scheduler Pod B (follower)
        X (crash)               │                        │
                           TTL expires (30s)              │
                                │                        │
                                │◄──try acquire lock─────│
                                │──success!──────────────►
                                │                        │ (now leader)
                                │                        │──poll DB for
                                │                        │  due schedules
                                │                        │──fire missed/due
```

**Total downtime for schedules**: Up to 30 seconds (TTL) + next poll interval (1 second)  
**Missed executions**: Handled by `missedExecutionPolicy` per schedule  
**Risk of double-fire**: Near-zero. Pod A crashed before acquiring; Pod B fires once only.

---

### Scenario F-007: Thundering Herd After Kafka Consumer Group Reset

**Trigger**: Operator resets a consumer group offset to replay messages  
**Detection**: Sudden spike in job processing attempts; duplicate execution attempts  

**System Behavior**:
- All messages are re-delivered from the reset offset
- Forge SDK's lease acquisition prevents duplicate handler execution (at most one worker holds lease per job)
- Jobs already in `COMPLETED` state: Forge SDK detects status before acquiring lease and skips
- Idempotency keys prevent duplicate business effects if the handler is idempotent

**Mitigation**:
```java
// SDK pre-execution check
JobDetail jobDetail = forgeApiClient.getJob(message.getJobId());

if (jobDetail.getStatus().isTerminal()) {
    log.info("Job {} already in terminal state {} — skipping execution", 
        message.getJobId(), jobDetail.getStatus());
    commitOffset(record);  // Commit offset to avoid re-delivery
    return;
}
```

---

### Scenario F-008: Retry Storm

**Trigger**: A bug causes all jobs of type X to fail permanently. maxAttempts is set too high (e.g., 50). Thousands of jobs are in continuous retry loops.  

**Detection**: `forge.job.retry.total` metric spikes; DLQ backlog grows; Kafka topic lag for `forge.jobs.retry` increases  

**System Behavior Without Protection**:
- Thousands of jobs retrying simultaneously hammer downstream services
- Retry traffic amplifies the original failure

**Forge Protections**:
1. Exponential backoff with jitter distributes retries over time
2. Per-namespace concurrency quota limits total retry throughput
3. Alert fires when retry rate exceeds threshold
4. Operator can pause all retries for a namespace: `POST /v1/admin/namespaces/{ns}/pause-retries`
5. Operator can override max attempts: `PATCH /v1/jobs/bulk { "maxAttempts": 3, "filter": {"type": "X", "status": "RETRYING"} }`

---

### Scenario F-009: Handler Hangs Indefinitely (Livelock)

**Trigger**: Handler calls an external service that never returns  
**Detection**: Heartbeat Monitor detects that the job has been RUNNING longer than `job_execution_timeout` (default 10 minutes)  

**System Behavior**:
- Heartbeat Monitor checks `started_at + job_execution_timeout < NOW()` for all RUNNING jobs
- If exceeded: job transitions to `TIMED_OUT`; Redis lease is forcibly deleted
- Worker continues running but its status update calls return `409 Conflict` (job no longer RUNNING)
- Worker's thread is now occupied with a zombie execution — if no new jobs arrive, the thread recovers when the external call eventually returns or errors

**Resolution**: Worker pods with hung threads will be eventually recycled by Kubernetes liveness probe if the pod's heap becomes exhausted. Alternatively, operators can manually drain the worker pod.

---

### Scenario F-010: Database Schema Migration Failure

**Trigger**: A Flyway/Liquibase migration fails midway during deployment  

**System Behavior**:
- Spring Boot fails to start (migration runs before application context)
- Kubernetes pod enters `CrashLoopBackoff`
- Old pods continue running (Kubernetes rolling update pauses on crash)
- **No impact to running system** — old pods are unaffected

**Recovery**:
1. Revert the migration change and redeploy
2. Or fix the migration script and redeploy
3. If data was partially written: apply corrective migration

**Prevention**:
- All migrations are tested in staging before production
- `validateOnMigrate=true` ensures schema matches expected state
- Migrations are backward-compatible: never drop a column in the same migration that stops using it

---

### Scenario F-011: Accidental Mass Job Cancellation

**Trigger**: Operator calls `POST /v1/jobs/bulk-cancel` with a too-broad filter  

**Detection**: Audit log records the bulk cancel with actor, timestamp, and filter  
**Impact**: Potentially thousands of valid jobs cancelled  

**Recovery**:
- Cancelled jobs cannot be "un-cancelled" (terminal state)
- Recovery requires re-submitting jobs from the original source system
- Audit log provides full information: which jobs were cancelled, by whom, when

**Prevention**:
- Bulk operations require a `dryRun=true` flag first to preview impact
- Bulk operations capped at 1000 jobs per call (pagination required for larger sets)
- Bulk operations require `admin:bulk-cancel` scope (restricted to platform team)
- Rate limiting on bulk operations: 1 bulk operation per minute per namespace

---

## 4. Recovery Runbooks

### RB-001: Job Stuck in RUNNING (Orphaned)

```bash
# 1. Identify the job
GET /v1/jobs/{jobId}
# Look for: currentWorkerId, lastHeartbeatAt

# 2. Check if worker is alive
GET /v1/workers/{workerId}
# Look for: status, lastHeartbeatAt

# 3. If worker is OFFLINE but job is still RUNNING:
# Heartbeat Monitor should have detected this — check its logs
kubectl logs -n forge-control-plane -l app=forge-heartbeat-monitor --tail=100

# 4. Manual recovery (if monitor failed):
POST /v1/admin/jobs/{jobId}/force-timeout
# This transitions RUNNING → TIMED_OUT → will be retried
```

### RB-002: DLQ Growing Fast

```bash
# 1. Identify the failing job type
GET /v1/dlq?namespace={ns}&status=PENDING&size=5
# Look at: job_type, final_error_class

# 2. Check error patterns in Kibana
# Query: namespace:{ns} AND jobType:{type} AND level:ERROR

# 3. Pause retries while investigating
POST /v1/admin/namespaces/{ns}/pause-retries

# 4. Fix the root cause (e.g., fix the downstream service)

# 5. Resume retries
POST /v1/admin/namespaces/{ns}/resume-retries

# 6. Bulk replay DLQ
POST /v1/dlq/replay/bulk
{
  "namespace": "{ns}",
  "jobType": "{type}",
  "deadAfter": "{incident-start-time}",
  "resetAttemptCount": true
}
```

### RB-003: Outbox Lag Growing

```bash
# 1. Check outbox pending count
GET /actuator/metrics/forge.outbox.pending.count

# 2. Check Outbox Relay logs
kubectl logs -n forge-control-plane -l app=forge-outbox-relay --tail=200

# 3. Check Kafka connectivity from relay
kubectl exec -n forge-control-plane {relay-pod} -- \
  kafka-topics.sh --list --bootstrap-server {kafka-server}

# 4. If relay is down, restart
kubectl rollout restart deployment/forge-outbox-relay -n forge-control-plane

# 5. If Kafka is down, relay will auto-resume when Kafka recovers
# Monitor: forge.outbox.relay.latency metric
```

---

## 5. Invariants That Must Always Hold

These are the non-negotiable correctness properties of Forge:

| # | Invariant | Mechanism |
|---|-----------|-----------|
| 1 | A submitted job is never silently lost | Outbox Pattern + atomic DB transaction |
| 2 | A job in COMPLETED state is never re-executed | Terminal state immutability + SDK pre-check |
| 3 | At most one worker executes a given job at a time | Redis SET NX lease |
| 4 | A job's attempt count only increases | Domain aggregate enforces monotonicity |
| 5 | A job moved to DLQ has an observable error reason | Required field in DLQ entry schema |
| 6 | Worker failure never causes silent job abandonment | Heartbeat Monitor + lease TTL |
| 7 | Same idempotency key → same job ID | Unique DB constraint + application check |
| 8 | Namespace isolation is never violated | DB row-level namespace_id + API key scope |
| 9 | Audit log is append-only and never modified | No UPDATE/DELETE on audit_log table |
| 10 | Kafka offset is committed only after terminal state | Manual offset commit in SDK |

---

*Next: [Chapter 16 — Scaling Strategy & Future Improvements](./RFC-0001-ch16-scaling-future.md)*
