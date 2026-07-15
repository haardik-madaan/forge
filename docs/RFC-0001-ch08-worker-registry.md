# RFC-0001 — Chapter 8: Worker Registry & Heartbeat System

**Status:** DRAFT  
**Chapter:** 08 of 16  
**Previous:** [Retry & DLQ Engine](./RFC-0001-ch07-retry-dlq.md)  
**Next:** [Job Persistence & Outbox](./RFC-0001-ch09-persistence-outbox.md)

---

## 1. Purpose

This chapter defines how Forge tracks worker liveness, detects failures, reclaims stuck jobs, and maintains an accurate real-time registry of all worker instances across the cluster.

The Worker Registry and Heartbeat System are the "immune system" of Forge — they detect and respond to worker failures before they cause silent job loss.

---

## 2. Problem Statement

In a distributed system, processes fail silently. A worker pod may:
- Be OOM-killed by Kubernetes
- Lose network connectivity
- Enter an infinite loop (livelock)
- Crash due to a JVM bug
- Be terminated during a rolling deployment

In all these cases, the job the worker was processing will remain in `RUNNING` state indefinitely unless Forge detects the failure and reclaims the job.

Without a heartbeat system, `RUNNING` jobs become orphans — neither completed nor failed — causing resource starvation and invisible data loss.

---

## 3. Design Goals

| Goal | Description |
|------|-------------|
| **Liveness detection** | Detect worker failure within 60–90 seconds |
| **Lease reclamation** | Orphaned jobs are reclaimed and retried automatically |
| **No false positives** | A slow-but-alive worker should not be declared dead |
| **Real-time dashboard** | Operators see all online workers and their active jobs |
| **Graceful deregistration** | Planned shutdowns are cleanly handled |
| **Pod restarts transparent** | Worker pod restart should not require manual intervention |

---

## 4. Two-Layer Liveness Design

Forge uses a **two-layer** approach:

```
Layer 1: Redis Heartbeat Key (fast, ephemeral)
Layer 2: PostgreSQL Worker Record (slow, durable)

Why two layers?
- Redis: Instant liveness check (< 1ms). TTL-based expiry is automatic.
- PostgreSQL: Durable worker registry. Dashboard reads from here.
  Without Redis, every liveness check would need a DB query.
```

---

## 5. Heartbeat Protocol (SDK Side)

```java
/**
 * The Forge SDK sends heartbeats on two channels:
 * 1. Redis: SETEX (fast, ephemeral liveness signal)
 * 2. Forge API: POST /v1/workers/{id}/heartbeat (durable registry update)
 *
 * The Forge API handles both channels internally.
 */
@Component
public class HeartbeatReporter {
    
    private final ForgeApiClient forgeApiClient;
    private final ScheduledExecutorService scheduler;
    private final WorkerState workerState;
    
    @PostConstruct
    public void startHeartbeat() {
        int intervalSeconds = props.getHeartbeatInterval().toSecondsPart();
        
        scheduler.scheduleAtFixedRate(
            this::sendHeartbeat, 
            0, 
            intervalSeconds, 
            TimeUnit.SECONDS
        );
    }
    
    private void sendHeartbeat() {
        try {
            HeartbeatRequest request = HeartbeatRequest.builder()
                .workerId(workerState.getWorkerId())
                .activeJobIds(workerState.getActiveJobIds())
                .activeJobCount(workerState.getActiveJobCount())
                .occurredAt(Instant.now())
                .build();
            
            forgeApiClient.sendHeartbeat(request);
            
            meterRegistry.counter("forge.worker.heartbeat.sent").increment();
            
        } catch (Exception e) {
            // Log but don't crash — a missed heartbeat is handled by the monitor
            log.warn("Heartbeat send failed (worker={}, error={}). Will retry next cycle.", 
                workerState.getWorkerId(), e.getMessage());
            
            meterRegistry.counter("forge.worker.heartbeat.failed").increment();
        }
    }
    
    /**
     * Start a per-job heartbeat tracking entry.
     * Returns a handle to stop tracking when job completes.
     */
    public HeartbeatHandle startJobHeartbeat(UUID jobId) {
        workerState.addActiveJob(jobId);
        
        return () -> {
            workerState.removeActiveJob(jobId);
        };
    }
}
```

---

## 6. Forge API: Heartbeat Handler

```java
@RestController
@RequestMapping("/v1/workers")
public class WorkerController {
    
    @PostMapping("/{workerId}/heartbeat")
    public ResponseEntity<Void> heartbeat(
            @PathVariable String workerId,
            @RequestBody HeartbeatRequest request,
            @AuthenticationPrincipal ForgePrincipal principal) {
        
        // 1. Update Redis heartbeat key (primary liveness check)
        String redisKey = "forge:heartbeat:" + workerId;
        String redisValue = objectMapper.writeValueAsString(request);
        redisTemplate.opsForValue().set(redisKey, redisValue, leaseTtl);
        
        // 2. Update PostgreSQL worker record (durable registry)
        workerRepository.updateHeartbeat(workerId, request.getActiveJobIds(), Instant.now());
        
        // 3. Publish heartbeat event to Kafka (for dashboard/monitoring)
        eventPublisher.publish(new WorkerHeartbeatEvent(workerId, request));
        
        return ResponseEntity.ok().build();
    }
}
```

---

## 7. Heartbeat Monitor (Forge Control Plane)

```java
/**
 * Scans for workers with stale heartbeats and reclaims their orphaned jobs.
 * Runs as a singleton in the Forge control plane.
 * Leader election ensures only one Monitor instance runs at a time.
 */
@Component
@Slf4j
public class HeartbeatMonitor {
    
    private static final Duration HEARTBEAT_TIMEOUT = Duration.ofSeconds(60);
    
    /**
     * Runs every 10 seconds. Checks all RUNNING jobs for stale heartbeats.
     * Uses Redis as primary check (fast), falls back to DB timestamps.
     */
    @Scheduled(fixedDelay = 10000)
    public void detectStaleWorkers() {
        if (!leaderElection.isLeader()) {
            return;  // Only leader runs this
        }
        
        // Find all workers that haven't sent a heartbeat in HEARTBEAT_TIMEOUT
        Instant cutoffTime = Instant.now().minus(HEARTBEAT_TIMEOUT);
        
        List<Worker> staleWorkers = workerRepository.findWorkersWithHeartbeatBefore(cutoffTime);
        
        for (Worker staleWorker : staleWorkers) {
            // Double-check Redis (Redis may have the latest heartbeat, DB may be behind)
            String redisKey = "forge:heartbeat:" + staleWorker.getId();
            boolean redisAlive = redisTemplate.hasKey(redisKey);
            
            if (redisAlive) {
                // Worker is still alive per Redis — update DB from Redis
                updateWorkerFromRedis(staleWorker, redisKey);
                continue;
            }
            
            // Worker is genuinely stale — declare offline
            log.warn("Worker {} declared OFFLINE (last heartbeat: {})", 
                staleWorker.getId(), staleWorker.getLastHeartbeatAt());
            
            reclaimWorkerJobs(staleWorker);
            
            workerRepository.updateStatus(staleWorker.getId(), WorkerStatus.OFFLINE);
            
            eventPublisher.publish(new WorkerOfflineEvent(staleWorker));
            
            meterRegistry.counter("forge.worker.offline", 
                "worker_pool", staleWorker.getWorkerPool(),
                "namespace", staleWorker.getNamespace()).increment();
        }
    }
    
    private void reclaimWorkerJobs(Worker staleWorker) {
        // Find all RUNNING jobs owned by this worker
        List<Job> orphanedJobs = jobRepository.findRunningJobsByWorkerId(staleWorker.getId());
        
        log.warn("Reclaiming {} orphaned jobs from stale worker {}", 
            orphanedJobs.size(), staleWorker.getId());
        
        for (Job job : orphanedJobs) {
            try {
                // Transition to TIMED_OUT
                stateMachine.transition(job, JobStatus.TIMED_OUT, 
                    TransitionContext.of("heartbeat_monitor", "Worker declared OFFLINE"));
                
                jobRepository.save(job);
                
                // Notify Retry Engine via event
                eventPublisher.publish(new JobTimedOutEvent(job, staleWorker));
                
                meterRegistry.counter("forge.job.timed_out",
                    "namespace", job.getNamespace(),
                    "job_type", job.getType()).increment();
                    
            } catch (Exception e) {
                log.error("Failed to reclaim orphaned job {}: {}", job.getId(), e.getMessage(), e);
            }
        }
        
        // Release Redis lease for all orphaned jobs
        orphanedJobs.forEach(job -> {
            redisTemplate.delete("forge:lease:" + job.getId());
        });
    }
}
```

---

## 8. Worker Lease System

The worker lease prevents two workers from concurrently executing the same job:

```java
@Service
public class RedisWorkerLeaseStore {
    
    private static final String LEASE_KEY_PREFIX = "forge:lease:";
    
    /**
     * Attempt to acquire an exclusive lease for a job.
     * Returns true only if this worker successfully acquired the lease.
     * 
     * Implemented using Redis SET NX (atomic set if not exists).
     */
    public boolean acquireLease(UUID jobId, String workerId, Duration leaseTtl) {
        String key = LEASE_KEY_PREFIX + jobId;
        
        // SET key workerId NX PX ttlMs
        // NX = only set if key does not exist (atomic)
        // PX = expire after milliseconds
        Boolean acquired = redisTemplate.opsForValue().setIfAbsent(
            key, workerId, leaseTtl
        );
        
        if (Boolean.TRUE.equals(acquired)) {
            log.debug("Lease acquired for job {} by worker {}", jobId, workerId);
            return true;
        } else {
            String currentOwner = (String) redisTemplate.opsForValue().get(key);
            log.debug("Lease for job {} already held by worker {}", jobId, currentOwner);
            return false;
        }
    }
    
    /**
     * Release the lease. Only the owning worker can release its own lease.
     * Uses a Lua script to ensure atomicity of check-and-delete.
     */
    public boolean releaseLease(UUID jobId, String workerId) {
        String key = LEASE_KEY_PREFIX + jobId;
        
        // Lua script: check value matches workerId, then delete atomically
        String luaScript = """
            if redis.call('get', KEYS[1]) == ARGV[1] then
                return redis.call('del', KEYS[1])
            else
                return 0
            end
            """;
        
        Long result = redisTemplate.execute(
            new DefaultRedisScript<>(luaScript, Long.class),
            List.of(key),
            workerId
        );
        
        boolean released = Long.valueOf(1L).equals(result);
        if (released) {
            log.debug("Lease released for job {} by worker {}", jobId, workerId);
        } else {
            log.warn("Lease for job {} could not be released by worker {} (already expired or stolen)", 
                jobId, workerId);
        }
        return released;
    }
    
    /**
     * Extend the lease TTL. Called periodically by long-running jobs to prevent
     * the Heartbeat Monitor from reclaiming an active job.
     */
    public boolean extendLease(UUID jobId, String workerId, Duration extension) {
        String key = LEASE_KEY_PREFIX + jobId;
        
        String luaScript = """
            if redis.call('get', KEYS[1]) == ARGV[1] then
                return redis.call('pexpire', KEYS[1], ARGV[2])
            else
                return 0
            end
            """;
        
        Long result = redisTemplate.execute(
            new DefaultRedisScript<>(luaScript, Long.class),
            List.of(key),
            workerId,
            String.valueOf(extension.toMillis())
        );
        
        return Long.valueOf(1L).equals(result);
    }
}
```

---

## 9. Worker Registry API

```
# Register a worker (called by SDK on startup)
POST /v1/workers/register
{
  "workerId": "ai-worker-7d9f2b-xyz",
  "namespace": "ai-team",
  "workerPool": "ai-worker-pool",
  "host": "10.0.1.47",
  "port": 8080,
  "handledJobTypes": ["AI_DOCUMENT_SUMMARY", "OCR_PROCESS"],
  "sdkVersion": "1.3.2",
  "metadata": {
    "podName": "ai-worker-deployment-7d9f2b",
    "podNamespace": "forge-workers",
    "version": "2.1.0"
  }
}

---

# List all workers (control plane / dashboard)
GET /v1/workers?namespace=ai-team&status=ONLINE

Response:
{
  "workers": [
    {
      "workerId": "ai-worker-7d9f2b-xyz",
      "namespace": "ai-team",
      "workerPool": "ai-worker-pool",
      "host": "10.0.1.47",
      "status": "ONLINE",
      "activeJobCount": 3,
      "lastHeartbeatAt": "2026-07-11T10:01:10Z",
      "handledJobTypes": ["AI_DOCUMENT_SUMMARY", "OCR_PROCESS"],
      "registeredAt": "2026-07-11T08:00:00Z"
    }
  ]
}

---

# Get worker details with active jobs
GET /v1/workers/{workerId}

---

# Deregister worker (called by SDK on graceful shutdown)
DELETE /v1/workers/{workerId}

---

# Drain a worker (stop sending new jobs, allow in-flight to complete)
PUT /v1/workers/{workerId}/drain
```

---

## 10. Worker Status Lifecycle

```
         register()
             │
             ▼
         ┌────────┐
         │ ONLINE │◄─────────────────────────────┐
         └───┬────┘                              │
             │                                   │ heartbeat resumed
             │ heartbeat                         │
             │ degraded (some failures)          │
             ▼                                   │
         ┌──────────┐                            │
         │ DEGRADED │──────────────────────────►│
         └───┬──────┘  heartbeat restored        │
             │                                   │
             │ heartbeat timeout                 │
             ▼                                   │
         ┌─────────┐                             │
         │ OFFLINE │  (jobs reclaimed)           │
         └───┬─────┘                             │
             │                                   │
             │ worker restarts and re-registers  │
             └───────────────────────────────────┘

        drain() can be called from ONLINE or DEGRADED
             │
             ▼
         ┌────────┐
         │DRAINING│ (no new job assignments, in-flight continue)
         └───┬────┘
             │ all in-flight complete
             ▼
         ┌──────────┐
         │DEREGISTERED│ (worker shutdown complete)
         └────────────┘
```

---

## 11. Graceful Shutdown Sequence

```
Worker (SDK)        Kubernetes        Forge API         Redis
    │                    │                 │               │
    │◄──SIGTERM──────────│                 │               │
    │                    │                 │               │
    │──drain()────────────────────────────►               │
    │  (stop new job pickup)               │               │
    │  (update status=DRAINING)            │               │
    │                    │                 │               │
    │  (wait for in-flight jobs to complete)              │
    │  (max gracefulShutdownTimeout = 5 min)              │
    │                    │                 │               │
    │──deregister()───────────────────────►               │
    │                    │                 │──DEL heartbeat►
    │                    │                 │──status=DEREGISTERED
    │◄──200 OK───────────────────────────│               │
    │──shutdown JVM──────│                 │               │
```

---

## 12. Redis Key Schema

```
# Worker heartbeat liveness
forge:heartbeat:{workerId}           → JSON heartbeat payload   TTL: heartbeatTimeout (60s)

# Job execution lease
forge:lease:{jobId}                  → workerId                 TTL: leaseTtl (90s)

# Scheduler leader lock
forge:scheduler:leader               → podId                    TTL: 30s

# Heartbeat monitor leader lock
forge:heartbeat-monitor:leader       → podId                    TTL: 30s

# Job cancellation signal
forge:cancel:{jobId}                 → cancelledBy              TTL: 24h (long enough for worker to see)

# Namespace rate limit counter
forge:ratelimit:{namespaceId}:{minute} → count                  TTL: 70s (expire after minute window)
```

---

## 13. Failure Scenarios

| Scenario | Detection | Recovery |
|----------|-----------|----------|
| Worker OOM kill | Heartbeat timeout (60s) | Heartbeat Monitor reclaims jobs → TIMED_OUT → Retry |
| Network partition between worker and Redis | Lease expires | Another worker can acquire lease; idempotency prevents double execution |
| Network partition between worker and Forge API | Heartbeat can't be sent | Redis TTL expires → Monitor declares offline → reclaims |
| Forge API unavailable | Worker can't report status | Worker continues executing; buffers completion locally; retries API call |
| Redis unavailable | Lease acquisition fails | Worker falls back to PostgreSQL advisory locks (slower but correct) |
| Kubernetes rolling deployment | Graceful shutdown with SIGTERM | SDK completes in-flight jobs within `gracefulShutdownTimeout` |

---

*Next: [Chapter 9 — Job Persistence & Outbox Pattern](./RFC-0001-ch09-persistence-outbox.md)*
