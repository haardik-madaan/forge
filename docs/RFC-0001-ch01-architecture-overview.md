# RFC-0001 — Chapter 1: System Architecture Overview

**Status:** DRAFT  
**Chapter:** 01 of 16  
**Previous:** [Master Index](./RFC-0001-forge-architecture.md)  
**Next:** [Domain Model](./RFC-0001-ch02-domain-model.md)

---

## 1. Purpose

This chapter establishes the high-level system architecture of Forge — its components, their responsibilities, how they communicate, and the reasoning behind each major architectural decision.

This document is intended to be read before any implementation begins. Every decision here carries downstream consequences across all other chapters.

---

## 2. Problem Statement

A platform serving hundreds of engineering teams must solve fundamentally different problems than a product serving end-users:

1. **Heterogeneous workloads**: Email sends, AI inference, video transcoding, and payment reconciliation have wildly different SLA requirements, resource profiles, and failure tolerances.
2. **Team isolation**: Team A's failures must never impact Team B's job execution.
3. **Operational simplicity**: Platform operators must be able to understand system health at a glance.
4. **API stability**: Teams integrate against Forge APIs. Breaking changes are unacceptable without versioning.
5. **Independent deployability**: Every Forge component must be deployable, scalable, and rollable independently.

---

## 3. Design Goals

| Goal | Metric |
|------|--------|
| Job submit latency | p99 < 50ms (API acknowledgment) |
| Job execution startup latency | p99 < 500ms after Kafka publication |
| Job state query latency | p99 < 20ms (Redis cache) |
| System throughput | 100,000 jobs/min per Kafka partition group |
| Fault tolerance | Zero job loss on single-node failure |
| Horizontal scalability | Linear throughput increase with worker nodes |

---

## 4. Design Decisions

### Decision 1: Microservices over Monolith

**Why:** Forge's components have fundamentally different scaling profiles:
- The Scheduler runs on a single leader node (leader election).
- The API layer scales horizontally with request volume.
- Workers scale based on job queue depth (auto-scaled by HPA).
- The Heartbeat monitor runs as a lightweight singleton.

A monolith forces all of these to scale together, wasting resources and coupling unrelated failure domains.

**Trade-off:** Increased operational complexity (service discovery, network latency between components). Mitigated by running within the same Kubernetes cluster and using internal service mesh.

### Decision 2: PostgreSQL as Source of Truth

**Why:** Kafka is a log, not a database. Job state (PENDING → RUNNING → COMPLETED) must survive Kafka topic compaction, broker restarts, and consumer group resets. PostgreSQL with ACID guarantees is the only reliable source of job truth.

**Trade-off:** PostgreSQL can become a bottleneck under very high write throughput. Mitigated by write batching, connection pooling (HikariCP), and read replicas for job status queries.

### Decision 3: Outbox Pattern for Kafka Publication

**Why:** Without the Outbox Pattern, a job can be persisted to PostgreSQL but fail to publish to Kafka (or vice versa), causing inconsistency. The Outbox Pattern ensures both happen atomically: write job + outbox record in a single DB transaction, then a separate relay process publishes to Kafka.

**Trade-off:** Additional latency (outbox relay polling interval, default 100ms). This is acceptable because job submission is acknowledged immediately after DB write — Kafka publication is asynchronous.

### Decision 4: Redis for Ephemeral State

**Why:** Worker heartbeats, job execution locks, and in-flight status are read far more frequently than they are written. Storing them in PostgreSQL would create read amplification. Redis TTL-based keys perfectly model heartbeat liveness without cleanup overhead.

**Trade-off:** Redis data is not persistent by default. This is intentional — ephemeral state should not survive a Redis restart. Persistent state is always in PostgreSQL.

### Decision 5: Kafka for Job Dispatch

**Why:** Kafka provides durable, ordered, partitioned, replayable job dispatch with consumer group semantics. This gives Forge:
- At-least-once delivery guarantees
- Horizontal consumer scaling via partition assignment
- Natural rate limiting via consumer lag monitoring
- Replay capability for DLQ processing

**Trade-off:** Kafka is operationally complex. Teams must not manage Kafka directly — this is Forge's responsibility.

---

## 5. High-Level Architecture

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                              CLIENT APPLICATIONS                             │
│   (AI Team, Payments Team, Notifications Team, Reports Team, ...)            │
└────────────────────────────────┬────────────────────────────────────────────┘
                                 │  REST API (submit, cancel, query)
                                 ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                           FORGE API GATEWAY                                  │
│                                                                               │
│  ┌─────────────────┐  ┌─────────────────┐  ┌─────────────────────────────┐  │
│  │  Job Submit API │  │  Job Query API  │  │  Admin / Namespace API      │  │
│  │  /v1/jobs       │  │  /v1/jobs/{id}  │  │  /v1/admin/namespaces       │  │
│  └────────┬────────┘  └────────┬────────┘  └─────────────────────────────┘  │
│           │                    │ (Redis cache)                                │
└───────────┼────────────────────┼────────────────────────────────────────────┘
            │                    │
            ▼                    ▼
┌─────────────────┐     ┌─────────────────┐
│   PostgreSQL    │     │      Redis       │
│  (Job Store)    │     │  (Job Status     │
│  (Outbox)       │     │   Worker Lease   │
│  (Exec History) │     │   Heartbeats)    │
└────────┬────────┘     └─────────────────┘
         │
         │ Outbox Relay (polling)
         ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                          APACHE KAFKA CLUSTER                                │
│                                                                               │
│  forge.jobs.critical    forge.jobs.high    forge.jobs.normal  forge.jobs.low │
│  forge.jobs.dlq         forge.jobs.scheduled                                 │
│  forge.events.job-lifecycle   forge.events.worker-heartbeat                  │
└──────────────────────────────────┬──────────────────────────────────────────┘
                                   │ Consumer Groups per Worker Pool
                 ┌─────────────────┼──────────────────────┐
                 ▼                 ▼                       ▼
┌──────────────────────┐ ┌──────────────────┐ ┌─────────────────────────┐
│    AI Worker Pool    │ │ Payments Worker  │ │ Notifications Worker    │
│  ┌────────────────┐  │ │ Pool             │ │ Pool                    │
│  │  Forge SDK     │  │ │ ┌────────────┐  │ │ ┌─────────────────────┐ │
│  │  + SummaryHdlr │  │ │ │ Forge SDK  │  │ │ │ Forge SDK           │ │
│  └────────────────┘  │ │ │ + PayHdlr  │  │ │ │ + EmailHandler      │ │
│  ┌────────────────┐  │ │ └────────────┘  │ │ │ + SMSHandler        │ │
│  │  Forge SDK     │  │ └──────────────────┘ │ └─────────────────────┘ │
│  │  + OCR Handler │  │                      └─────────────────────────┘
│  └────────────────┘  │
└──────────────────────┘
         │
         │ Job lifecycle events (Kafka)
         ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                       FORGE CONTROL PLANE                                    │
│                                                                               │
│  ┌────────────────┐ ┌──────────────────┐ ┌──────────────┐ ┌──────────────┐ │
│  │  Scheduler     │ │  Retry Engine    │ │  Heartbeat   │ │  Metrics     │ │
│  │  Service       │ │  + DLQ Manager   │ │  Monitor     │ │  Aggregator  │ │
│  └────────────────┘ └──────────────────┘ └──────────────┘ └──────────────┘ │
└─────────────────────────────────────────────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                         OBSERVABILITY STACK                                  │
│   Prometheus / Grafana / Jaeger (OpenTelemetry) / Elasticsearch (ELK)        │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## 6. Component Inventory

| Component | Type | Technology | Scaling Model | SLA |
|-----------|------|------------|---------------|-----|
| **Forge API** | Stateless Service | Spring Boot + Spring Security | Horizontal (HPA) | p99 < 50ms |
| **Outbox Relay** | Background Process | Spring Scheduler | 1 per DB shard | — |
| **Scheduler Service** | Stateful (Leader) | Spring Scheduler + Redis Leader Election | Active-Passive | ±1s schedule accuracy |
| **Retry Engine** | Stateless Consumer | Spring Kafka | Horizontal | — |
| **DLQ Manager** | Stateless Consumer | Spring Kafka | Horizontal | — |
| **Heartbeat Monitor** | Singleton | Spring Scheduler | 1 per cluster | — |
| **Worker (SDK)** | Application | Forge SDK (Kafka Consumer) | Horizontal (HPA on lag) | Per job type SLA |
| **PostgreSQL** | Database | PostgreSQL 15 | Primary + Read Replicas | < 5ms p99 read |
| **Redis** | Cache / Lock Store | Redis 7 Cluster | Redis Cluster | < 1ms p99 |
| **Apache Kafka** | Message Broker | Kafka 3.x | Partition-based | — |
| **Prometheus** | Metrics | Prometheus + Micrometer | — | — |
| **Grafana** | Dashboard | Grafana | — | — |
| **Jaeger** | Tracing | OpenTelemetry + Jaeger | — | — |

---

## 7. Inter-Component Communication

| From | To | Protocol | Pattern |
|------|----|----------|---------|
| Client Application | Forge API | HTTPS REST | Request-Response |
| Forge API | PostgreSQL | JDBC | Synchronous Write |
| Forge API | Redis | Lettuce | Read (cache/status) |
| Outbox Relay | PostgreSQL | JDBC | Poll + Delete |
| Outbox Relay | Kafka | Kafka Producer | Fire-and-forget (idempotent) |
| Worker (Forge SDK) | Kafka | Kafka Consumer | Pull (consumer group) |
| Worker (Forge SDK) | Forge API | HTTPS REST | Heartbeat, status update |
| Worker (Forge SDK) | Redis | Lettuce | Lease lock |
| Retry Engine | Kafka | Kafka Consumer + Producer | Consume DLQ → re-publish |
| Scheduler | PostgreSQL | JDBC | Poll scheduled jobs |
| Scheduler | Kafka | Kafka Producer | Publish due jobs |
| Heartbeat Monitor | Redis | Lettuce | Read heartbeat keys |
| Heartbeat Monitor | PostgreSQL | JDBC | Mark stale jobs |
| All Components | Prometheus | Micrometer scrape | Push/pull metrics |
| All Components | Jaeger | OTLP | Trace spans |

---

## 8. Sequence Diagram: Happy Path Job Execution

```
Client App     Forge API    PostgreSQL    Outbox Relay    Kafka       Forge SDK    Worker Handler
    │               │              │              │           │              │              │
    │──submit(req)──►              │              │           │              │              │
    │               │──BEGIN TX────►              │           │              │              │
    │               │──INSERT job──►              │           │              │              │
    │               │──INSERT outbox►              │           │              │              │
    │               │──COMMIT TX───►              │           │              │              │
    │◄──{jobId}──────              │              │           │              │              │
    │               │              │              │           │              │              │
    │               │              │◄─poll unsent─│           │              │              │
    │               │              │──outbox rows─►              │           │              │
    │               │              │              │──publish──►│              │              │
    │               │              │──mark sent───►              │           │              │
    │               │              │              │           │              │              │
    │               │              │              │           │◄─poll msg────│              │
    │               │              │              │           │──deliver─────►              │
    │               │              │              │           │              │──acquireLease│
    │               │              │              │           │              │──UPDATE status=RUNNING
    │               │              │              │           │              │──execute()──►│
    │               │              │              │           │              │              │
    │               │              │              │           │              │◄─complete()──│
    │               │              │              │           │              │──UPDATE status=COMPLETED
    │               │              │              │           │──commit offset│              │
```

---

## 9. Data Flow Summary

```
[1] Client submits job via REST
[2] API validates, persists job (PENDING) + outbox record atomically
[3] API returns jobId immediately (async acknowledgment)
[4] Outbox Relay polls unpublished outbox records
[5] Relay publishes to Kafka topic (priority-based routing)
[6] Relay marks outbox record as published
[7] Worker (Forge SDK) consumes Kafka message
[8] SDK acquires distributed lease (Redis) — prevents duplicate execution
[9] SDK updates job status to RUNNING (PostgreSQL)
[10] SDK invokes JobHandler.execute(context)
[11] Handler completes → SDK marks COMPLETED, commits Kafka offset
[11a] Handler fails → SDK marks FAILED, increments attempt count
[12] Retry Engine reads FAILED jobs with remaining attempts → republishes
[13] Jobs exceeding max attempts → moved to DLQ
[14] All lifecycle events published to forge.events.job-lifecycle topic
[15] Metrics, traces, and logs emitted at each step
```

---

## 10. Failure Domain Isolation

Forge uses Kubernetes namespaces, Kafka consumer groups, and PostgreSQL row-level namespacing to ensure team isolation:

```
┌─────────────────────────────────┐
│  Namespace: ai-team             │
│  Kafka Group: forge-ai-team     │
│  Workers: 3–20 pods (HPA)       │
│  Quota: 1000 jobs/min           │
└─────────────────────────────────┘

┌─────────────────────────────────┐
│  Namespace: payments-team       │
│  Kafka Group: forge-payments    │
│  Workers: 5–50 pods (HPA)       │
│  Quota: 5000 jobs/min           │
└─────────────────────────────────┘
```

A Kafka consumer group reset in `ai-team` has zero effect on `payments-team`.

---

## 11. Alternatives Considered

| Alternative | Reason Rejected |
|-------------|----------------|
| **Temporal** | Heavyweight orchestration engine. Requires teams to learn Temporal's workflow DSL. Too opinionated for simple background jobs. |
| **Celery** | Python-only. Not appropriate for a Java/Spring ecosystem. |
| **AWS SQS + Lambda** | Vendor lock-in. Does not support on-premise or multi-cloud deployments. |
| **Quartz Scheduler** | Not distributed. Suitable only for single-JVM scheduling. |
| **Database polling only** | Does not scale. PostgreSQL LISTEN/NOTIFY does not support consumer groups or priority lanes at Kafka scale. |
| **Redis Streams** | Lower operational complexity than Kafka but lacks Kafka's replay semantics and partition-based scaling model. |

Kafka + PostgreSQL was chosen because it is the only combination that provides: durable ordered delivery, consumer group-based scaling, replay capability, and a reliable source of truth — all with first-class Spring integration.

---

## 12. Production Considerations

| Concern | Mitigation |
|---------|------------|
| Kafka broker unavailability | Outbox pattern buffers jobs in PostgreSQL; relay retries publication |
| PostgreSQL unavailability | API returns 503; in-flight workers continue processing from Kafka |
| Redis unavailability | Workers fall back to database-based locking (slower but correct) |
| Network partition between API and Kafka | Outbox relay bridges the gap — jobs are safe in PostgreSQL |
| Outbox relay crash | Stateless; restarts pick up from last unprocessed outbox record |
| Worker OOM/crash | Redis lease expires → Heartbeat Monitor reclaims → job requeued |

---

*Next: [Chapter 2 — Domain Model & Bounded Contexts](./RFC-0001-ch02-domain-model.md)*
