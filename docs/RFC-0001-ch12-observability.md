# RFC-0001 — Chapter 12: Observability — Metrics, Tracing & Logging

**Status:** DRAFT  
**Chapter:** 12 of 16  
**Previous:** [REST API & Authentication](./RFC-0001-ch11-api-auth.md)  
**Next:** [Database Schema](./RFC-0001-ch13-database-schema.md)

---

## 1. Purpose

This chapter defines the complete observability strategy for Forge — every metric, trace, and log event that the platform emits, along with the dashboards and alerts that make those signals actionable.

A platform that cannot be observed cannot be operated. Forge must make its internal state transparent to operators, platform engineers, and consuming teams.

---

## 2. Observability Pillars

```
┌─────────────────────────────────────────────────────────┐
│                  FORGE OBSERVABILITY                     │
│                                                         │
│  ┌───────────────┐  ┌──────────────┐  ┌─────────────┐  │
│  │    METRICS    │  │   TRACING    │  │   LOGGING   │  │
│  │               │  │              │  │             │  │
│  │  Micrometer   │  │  OpenTelm.   │  │  Logback    │  │
│  │  Prometheus   │  │  Jaeger      │  │  Logstash   │  │
│  │  Grafana      │  │              │  │  ELK Stack  │  │
│  │               │  │              │  │             │  │
│  │ WHAT happened │  │  HOW it      │  │  WHY it     │  │
│  │ and HOW OFTEN │  │  happened    │  │  happened   │  │
│  └───────────────┘  └──────────────┘  └─────────────┘  │
└─────────────────────────────────────────────────────────┘
```

---

## 3. Metrics

### 3.1 Metric Naming Convention

```
forge.{domain}.{resource}.{action}[.{unit}]

Examples:
forge.job.submit.total          ← Counter
forge.job.execution.duration    ← Timer/Histogram
forge.queue.depth               ← Gauge
forge.worker.active_count       ← Gauge
forge.dlq.entries               ← Counter
```

### 3.2 Complete Metrics Catalog

#### Job Lifecycle Metrics

| Metric | Type | Labels | Description |
|--------|------|--------|-------------|
| `forge.job.submitted.total` | Counter | `namespace`, `job_type`, `priority` | Total jobs submitted |
| `forge.job.completed.total` | Counter | `namespace`, `job_type`, `priority` | Total jobs completed |
| `forge.job.failed.total` | Counter | `namespace`, `job_type`, `priority`, `error_class` | Total job failures |
| `forge.job.cancelled.total` | Counter | `namespace`, `job_type`, `priority`, `cancelled_by` | Total cancellations |
| `forge.job.dead.total` | Counter | `namespace`, `job_type`, `priority` | Jobs reaching DLQ |
| `forge.job.expired.total` | Counter | `namespace`, `job_type` | Jobs expired before execution |
| `forge.job.execution.duration` | Timer | `namespace`, `job_type`, `priority`, `status` | Handler execution time |
| `forge.job.queue_time` | Timer | `namespace`, `job_type`, `priority` | Time spent in QUEUED state |
| `forge.job.total_duration` | Timer | `namespace`, `job_type` | Submit → Complete wall time |
| `forge.job.retry.total` | Counter | `namespace`, `job_type`, `attempt_number` | Retry events |
| `forge.job.escalated.total` | Counter | `namespace`, `from_priority`, `to_priority` | Priority escalations |
| `forge.job.active.count` | Gauge | `namespace`, `priority` | Currently active jobs |

#### Queue Metrics

| Metric | Type | Labels | Description |
|--------|------|--------|-------------|
| `forge.queue.depth` | Gauge | `priority`, `namespace` | Kafka consumer lag (pending messages) |
| `forge.queue.publish.total` | Counter | `topic`, `namespace` | Messages published to Kafka |
| `forge.queue.publish.latency` | Timer | `topic` | Time to publish to Kafka |
| `forge.outbox.pending.count` | Gauge | — | Unpublished outbox records |
| `forge.outbox.relay.latency` | Timer | — | Time from outbox write to Kafka publish |

#### Worker Metrics

| Metric | Type | Labels | Description |
|--------|------|--------|-------------|
| `forge.worker.registered.count` | Gauge | `namespace`, `worker_pool` | Online workers |
| `forge.worker.offline.total` | Counter | `namespace`, `worker_pool` | Worker offline events |
| `forge.worker.heartbeat.sent.total` | Counter | `worker_id` | Heartbeats sent by worker |
| `forge.worker.heartbeat.failed.total` | Counter | `worker_id` | Failed heartbeat sends |
| `forge.worker.active_jobs.count` | Gauge | `worker_id`, `namespace` | Active jobs per worker |
| `forge.worker.thread_utilization` | Gauge | `worker_id`, `priority` | Thread pool saturation |
| `forge.job.timed_out.total` | Counter | `namespace`, `job_type` | Heartbeat timeout events |

#### DLQ Metrics

| Metric | Type | Labels | Description |
|--------|------|--------|-------------|
| `forge.dlq.size` | Gauge | `namespace` | Pending DLQ entries |
| `forge.dlq.entries.total` | Counter | `namespace`, `job_type`, `priority` | Jobs moved to DLQ |
| `forge.dlq.replay.total` | Counter | `namespace`, `replayed_by` | DLQ replays |
| `forge.dlq.discard.total` | Counter | `namespace` | DLQ discards |

#### Scheduler Metrics

| Metric | Type | Labels | Description |
|--------|------|--------|-------------|
| `forge.schedule.fired.total` | Counter | `namespace`, `schedule_name` | Schedule fires |
| `forge.schedule.skipped.total` | Counter | `namespace`, `schedule_name`, `reason` | Schedule skips |
| `forge.schedule.missed.total` | Counter | `namespace`, `schedule_name` | Missed executions |
| `forge.scheduler.leader` | Gauge | `pod_id` | 1=leader, 0=follower |

#### API Metrics

| Metric | Type | Labels | Description |
|--------|------|--------|-------------|
| `forge.api.request.total` | Counter | `endpoint`, `method`, `status_code`, `namespace` | Total API requests |
| `forge.api.request.duration` | Timer | `endpoint`, `method`, `namespace` | API latency |
| `forge.api.ratelimit.rejected.total` | Counter | `namespace` | Rate-limited requests |

### 3.3 Micrometer Configuration

```java
@Configuration
public class MetricsConfig {
    
    @Bean
    public MeterRegistryCustomizer<PrometheusMeterRegistry> commonTags() {
        return registry -> registry.config().commonTags(
            "service", "forge-api",
            "environment", "${spring.profiles.active}",
            "cluster", "${forge.cluster-name}",
            "pod", "${POD_NAME:unknown}"
        );
    }
    
    @Bean
    public TimedAspect timedAspect(MeterRegistry registry) {
        return new TimedAspect(registry);
    }
}

// Usage in application code:
@Service
public class SubmitJobUseCase {
    
    @Timed(value = "forge.job.submit", description = "Time taken to submit a job")
    public JobSubmitResponse execute(JobSubmitRequest request) { ... }
}
```

---

## 4. Distributed Tracing

### 4.1 Trace Architecture

```
Client App         Forge API           Outbox Relay           Worker
     │                  │                    │                    │
     │──POST /v1/jobs───►                   │                    │
     │                  │                   │                    │
     │   ╔══════════════════════════════════════════════════╗    │
     │   ║  Trace: abc123                                    ║    │
     │   ║  Span: forge.api.submit (10ms)                    ║    │
     │   ║    Span: forge.db.insert.job (3ms)                ║    │
     │   ║    Span: forge.db.insert.outbox (1ms)             ║    │
     │   ╚══════════════════════════════════════════════════╝    │
     │◄──202 Accepted────│                  │                    │
     │                  │                   │                    │
     │                  │  ╔════════════════════════╗           │
     │                  │  ║  Same Trace: abc123     ║           │
     │                  │  ║  Span: outbox.relay (5ms)║           │
     │                  │  ║    Span: kafka.publish   ║           │
     │                  │  ╚════════════════════════╝           │
     │                  │                  │                    │
     │                  │                  │  ╔═══════════════════════════╗
     │                  │                  │  ║  Same Trace: abc123        ║
     │                  │                  │  ║  Span: forge.job.execute   ║
     │                  │                  │  ║    Span: handler.execute   ║
     │                  │                  │  ║      Span: db.query        ║
     │                  │                  │  ║      Span: ai.inference     ║
     │                  │                  │  ╚═══════════════════════════╝
```

### 4.2 Trace Propagation

The `correlationId` submitted with a job is used as the trace ID, enabling end-to-end trace correlation from the submitting application through Forge to the handler:

```java
@Service
public class JobExecutionEngine {
    
    public void execute(JobDetail job, JobHandler handler) {
        // Restore trace context from job's correlationId
        SpanContext parentContext = SpanContext.createFromRemoteParent(
            TraceId.fromHex(job.getCorrelationId()),
            SpanId.getInvalid(),
            TraceFlags.getSampled(),
            TraceState.getDefault()
        );
        
        Context parentCtx = Context.root().with(Span.wrap(parentContext));
        
        Span span = tracer.spanBuilder("forge.job.execute")
            .setParent(parentCtx)           // Link to original trace
            .setAttribute("job.id", job.getId().toString())
            .setAttribute("job.type", job.getType())
            .setAttribute("job.namespace", job.getNamespace())
            .setAttribute("job.attempt", job.getAttemptCount())
            .setAttribute("worker.id", workerState.getWorkerId())
            .startSpan();
        
        try (Scope scope = span.makeCurrent()) {
            handler.execute(buildJobContext(job, span));
        } finally {
            span.end();
        }
    }
}
```

### 4.3 OpenTelemetry Configuration

```yaml
# Forge API application.yml
management:
  tracing:
    enabled: true
    sampling:
      probability: 1.0  # 100% for critical paths; reduce in high-traffic prod
  otlp:
    tracing:
      endpoint: http://jaeger-collector:4318/v1/traces

otel:
  service:
    name: forge-api
  exporter:
    otlp:
      endpoint: http://jaeger-collector:4318
  resource:
    attributes:
      service.version: ${app.version}
      deployment.environment: ${spring.profiles.active}
```

---

## 5. Structured Logging

### 5.1 Log Format

All Forge components emit structured JSON logs:

```json
{
  "timestamp": "2026-07-11T10:00:04.821Z",
  "level": "INFO",
  "logger": "com.forge.application.job.JobExecutionEngine",
  "thread": "forge-executor-3",
  "message": "Job completed successfully",
  "traceId": "abc123def456789",
  "spanId": "xyz789",
  "jobId": "550e8400-e29b-41d4-a716-446655440000",
  "namespace": "ai-team",
  "jobType": "AI_DOCUMENT_SUMMARY",
  "attemptNumber": 2,
  "workerId": "ai-worker-7d9f2b",
  "durationMs": 4821,
  "requestId": "req-abc123",
  "pod": "forge-api-deployment-5b9f4c",
  "environment": "production"
}
```

### 5.2 MDC (Mapped Diagnostic Context) Population

```java
/**
 * MDC is populated at job execution start and cleared at completion.
 * All log statements within a job execution automatically include job context.
 */
public void execute(JobDetail job, JobHandler handler) {
    MDC.put("jobId", job.getId().toString());
    MDC.put("namespace", job.getNamespace());
    MDC.put("jobType", job.getType());
    MDC.put("attemptNumber", String.valueOf(job.getAttemptCount()));
    MDC.put("workerId", workerState.getWorkerId());
    
    try {
        handler.execute(context);
        log.info("Job completed successfully");  // ← all MDC fields auto-included
    } finally {
        MDC.clear();
    }
}
```

### 5.3 Log Levels Policy

| Level | When to Use |
|-------|-------------|
| `ERROR` | Job failed with non-retryable error; worker declared offline; system component failures |
| `WARN` | Retry attempt; lease acquisition failed (another worker has it); heartbeat missed |
| `INFO` | Job submitted, started, completed; worker registered/deregistered; schedule fired |
| `DEBUG` | Internal state transitions; outbox relay processing; partition assignment changes |
| `TRACE` | Message deserialization; Redis operations; DB query details |

Production runs at `INFO` level. Debug logs are enabled per-namespace via runtime config change.

---

## 6. Grafana Dashboards

### 6.1 Forge Platform Overview Dashboard

```
╔══════════════════════════════════════════════════════════════════╗
║  FORGE PLATFORM OVERVIEW                          [1h] [auto ▼]  ║
╠══════════════════════════════════════════════════════════════════╣
║                                                                  ║
║  THROUGHPUT                 LATENCY               RELIABILITY   ║
║  ┌──────────────┐           ┌──────────────┐      ┌──────────┐  ║
║  │ 12,450       │           │ p50: 1.2s    │      │ 99.97%   │  ║
║  │ jobs/min     │           │ p95: 4.8s    │      │ success  │  ║
║  │ ▲ +8%        │           │ p99: 12.1s   │      │ rate     │  ║
║  └──────────────┘           └──────────────┘      └──────────┘  ║
║                                                                  ║
║  JOB STATUS BREAKDOWN (last 1h)                                  ║
║  ┌────────────────────────────────────────────────────────────┐  ║
║  │ ████████████████████ COMPLETED  (94.2%)                    │  ║
║  │ ████ RUNNING         (3.1%)                                │  ║
║  │ ██   PENDING         (1.4%)                                │  ║
║  │ █    FAILED          (0.8%)                                │  ║
║  │ ▌    DLQ             (0.5%)                                │  ║
║  └────────────────────────────────────────────────────────────┘  ║
║                                                                  ║
║  QUEUE DEPTH BY PRIORITY            ACTIVE WORKERS              ║
║  ┌────────────────────────┐         ┌─────────────────────────┐ ║
║  │ CRITICAL:    12        │         │ ai-team:       15 pods  │ ║
║  │ HIGH:        847       │         │ payments-team:  8 pods  │ ║
║  │ NORMAL:    3,214       │         │ notifications: 22 pods  │ ║
║  │ LOW:       8,901       │         │ reports-team:   5 pods  │ ║
║  └────────────────────────┘         └─────────────────────────┘ ║
╚══════════════════════════════════════════════════════════════════╝
```

### 6.2 Namespace-Level Dashboard

Per-namespace view filtering all metrics by namespace tag. Consuming teams see only their own data.

### 6.3 Key Dashboard Panels

| Panel | Visualization | Metric |
|-------|---------------|--------|
| Job throughput | Time series | `rate(forge.job.completed.total[1m])` |
| Job success rate | Stat gauge | `job.completed / (job.completed + job.failed)` |
| p99 execution time | Time series | `histogram_quantile(0.99, forge.job.execution.duration)` |
| DLQ growth | Time series | `rate(forge.dlq.entries.total[5m])` |
| Queue depth heatmap | Heatmap | `forge.queue.depth` by priority |
| Worker count | Gauge | `forge.worker.registered.count` |
| Retry rate | Time series | `rate(forge.job.retry.total[5m])` |
| API latency | Histogram | `forge.api.request.duration` |
| Error rate | Time series | `rate(forge.api.request.total{status_code=~"5.."}[1m])` |

---

## 7. Alerting Rules

```yaml
# Prometheus alerting rules (forge-alerts.yaml)
groups:
  - name: forge.job_health
    rules:
    
    - alert: ForgeHighDLQGrowthRate
      expr: rate(forge_dlq_entries_total[5m]) > 1
      for: 5m
      labels:
        severity: warning
      annotations:
        summary: "High DLQ growth rate in namespace {{ $labels.namespace }}"
        description: "{{ $value | humanize }} jobs/sec entering DLQ"
        runbook: "https://wiki.internal/forge/runbooks/high-dlq"
    
    - alert: ForgeCriticalQueueDepthHigh
      expr: forge_queue_depth{priority="critical"} > 100
      for: 2m
      labels:
        severity: critical
        pagerduty: "true"
      annotations:
        summary: "CRITICAL priority queue depth exceeds 100"
        description: "{{ $value }} messages pending in CRITICAL queue"
    
    - alert: ForgeJobSuccessRateLow
      expr: |
        (
          rate(forge_job_completed_total[5m])
          /
          (rate(forge_job_completed_total[5m]) + rate(forge_job_failed_total[5m]))
        ) < 0.95
      for: 10m
      labels:
        severity: warning
      annotations:
        summary: "Job success rate below 95% in {{ $labels.namespace }}"
    
    - alert: ForgeWorkerAllOffline
      expr: forge_worker_registered_count{status="ONLINE"} == 0
      for: 1m
      labels:
        severity: critical
        pagerduty: "true"
      annotations:
        summary: "All workers offline in namespace {{ $labels.namespace }}"
    
    - alert: ForgeOutboxRelayLagging
      expr: forge_outbox_pending_count > 1000
      for: 5m
      labels:
        severity: warning
      annotations:
        summary: "Outbox relay has {{ $value }} unpublished records"
    
    - alert: ForgeAPIHighLatency
      expr: histogram_quantile(0.99, forge_api_request_duration_seconds_bucket) > 2
      for: 5m
      labels:
        severity: warning
      annotations:
        summary: "Forge API p99 latency exceeds 2 seconds"
    
    - alert: ForgeSchedulerLeaderLost
      expr: sum(forge_scheduler_leader) == 0
      for: 2m
      labels:
        severity: critical
      annotations:
        summary: "Forge Scheduler has no leader — schedules not firing"
```

---

## 8. SDK Logger

The `JobContext` provides a structured logger that is pre-configured with job context:

```java
// Handler code
ctx.getLogger().info("Processing document {}", request.getDocumentId());
// Produces:
{
  "level": "INFO",
  "message": "Processing document doc-123",
  "jobId": "550e8400-...",
  "namespace": "ai-team",
  "jobType": "AI_DOCUMENT_SUMMARY",
  "attemptNumber": 2,
  "traceId": "abc123"
}

// Handlers can use all SLF4J log levels
ctx.getLogger().debug("Intermediate state: {}", intermediateResult);
ctx.getLogger().error("Unexpected condition", exception);
```

Handler logs are routed to the same log aggregation pipeline as Forge internal logs, allowing cross-system correlation in Kibana/Grafana Loki.

---

## 9. Health Endpoints

```java
@Component
public class ForgeHealthIndicator implements HealthIndicator {
    
    @Override
    public Health health() {
        // Check all critical dependencies
        boolean dbHealthy = checkPostgreSQL();
        boolean redisHealthy = checkRedis();
        boolean kafkaHealthy = checkKafka();
        
        if (!dbHealthy || !redisHealthy || !kafkaHealthy) {
            return Health.down()
                .withDetail("postgresql", dbHealthy ? "UP" : "DOWN")
                .withDetail("redis", redisHealthy ? "UP" : "DOWN")
                .withDetail("kafka", kafkaHealthy ? "UP" : "DOWN")
                .build();
        }
        
        return Health.up()
            .withDetail("postgresql", "UP")
            .withDetail("redis", "UP")
            .withDetail("kafka", "UP")
            .withDetail("outboxPending", outboxRepository.countUnpublished())
            .withDetail("activeWorkers", workerRepository.countByStatus(WorkerStatus.ONLINE))
            .build();
    }
}

// Kubernetes probes
GET /actuator/health/liveness   → 200 if JVM is alive
GET /actuator/health/readiness  → 200 if all dependencies are healthy
GET /actuator/health            → Full health details (auth required)
GET /actuator/metrics           → Prometheus metrics
GET /actuator/info              → Build and version info
```

---

*Next: [Chapter 13 — Database Schema (Full DDL)](./RFC-0001-ch13-database-schema.md)*
