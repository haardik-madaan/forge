# RFC-0001 — Chapter 16: Scaling Strategy & Future Improvements

**Status:** DRAFT  
**Chapter:** 16 of 16 (Final)  
**Previous:** [Failure Scenarios & Recovery](./RFC-0001-ch15-failure-recovery.md)  
**Back to:** [Master Index](./RFC-0001-forge-architecture.md)

---

## 1. Purpose

This final chapter defines Forge's scaling strategy at each growth phase, and outlines the roadmap of future improvements that would take Forge from a solid v1 platform to a world-class job orchestration system.

---

## 2. Current Scale Targets (v1)

| Dimension | Target | Mechanism |
|-----------|--------|-----------|
| Job submissions | 100,000 / minute (1,667/sec) | Horizontal API + Kafka |
| Concurrent jobs in execution | 10,000 | Worker pool scaling |
| Active namespaces | 200 | Namespace-level sharding |
| Job payload size | Up to 1MB (configurable) | Kafka max.message.bytes |
| Job retention | 30 days (configurable per namespace) | PostgreSQL partitioning + archival |
| Job history | Indefinite (cold storage) | S3 archival |
| Schedule accuracy | ±1 second | Redis leader election + 1s polling |

---

## 3. Scaling at Each Growth Phase

### Phase 1: Startup (0 → 10 teams, < 10K jobs/day)

```
Single PostgreSQL primary (no replicas)
Single Redis instance (no cluster)
3 Kafka brokers, minimal partitions
3 Forge API replicas (static, no HPA)
1–5 workers per namespace
```

Operational complexity: Low. A single engineer can operate the full platform.

### Phase 2: Growth (10 → 50 teams, 10K → 1M jobs/day)

```
PostgreSQL: primary + 2 read replicas
Redis: Redis Cluster (3 shards)
Kafka: increase partition counts; add brokers
Forge API: HPA (3–20 replicas)
Workers: KEDA-based auto-scaling
Outbox Relay: 2–3 instances (SKIP LOCKED for parallelism)
Monitoring: Full Grafana dashboards + alerting
```

Key actions:
- Enable read replica routing for job status queries
- Add Redis Cluster for horizontal cache scaling
- Implement namespace-based quota enforcement

### Phase 3: Scale (50+ teams, > 1M jobs/day)

```
PostgreSQL: horizontal sharding by namespace (Citus or PgBouncer pooling)
Redis: Redis Cluster (6+ shards)
Kafka: 50+ brokers for highest-throughput topics
Forge API: 20–100 replicas, multi-region
Workers: 100s of pods per namespace
Outbox Relay: Sharded by namespace group
```

Key actions:
- Implement PostgreSQL table partitioning by month
- Introduce Kafka multi-DC replication (MirrorMaker 2) for DR
- Add job payload offloading to object storage for large payloads (> 1MB)
- Consider splitting Forge API into domain-specific microservices (Job Service, Namespace Service, Schedule Service)

---

## 4. Database Scaling Deep Dive

### 4.1 Read Scaling

The `jobs` table is read-heavy for the dashboard and status queries. Read scaling strategy:

```
Write path:  Client → Forge API → PostgreSQL Primary
Read path 1: Client → Forge API → Redis Cache (hot job status)
Read path 2: Client → Forge API → PostgreSQL Read Replica (cold queries)
Read path 3: Dashboard → Analytics → ElasticSearch (aggregation queries)
```

### 4.2 Write Scaling

The `jobs` table write path is bounded by PostgreSQL's write throughput:
- PostgreSQL primary: ~10,000 writes/second (with SSD and proper config)
- At 100,000 jobs/minute = 1,667 jobs/second → well within limits
- At 1,000,000 jobs/minute = 16,667 jobs/second → approaching limits

At this scale, move to namespace-based sharding:

```
Shard 0: namespaces A-G     (PostgreSQL cluster 0)
Shard 1: namespaces H-N     (PostgreSQL cluster 1)
Shard 2: namespaces O-U     (PostgreSQL cluster 2)
Shard 3: namespaces V-Z     (PostgreSQL cluster 3)
```

The Forge API uses a `ShardRouter` to determine which cluster to query:

```java
public DataSource getDataSource(String namespace) {
    int shard = Math.abs(namespace.hashCode() % totalShards);
    return dataSources.get(shard);
}
```

### 4.3 Schema Archival

Jobs older than retention period are archived to S3:

```java
@Scheduled(cron = "0 0 3 * * ?")  // 3 AM UTC daily
public void archiveExpiredJobs() {
    // Write terminal jobs older than retention to S3
    // S3 path: s3://forge-archive/{namespace}/{year}/{month}/{day}/jobs.parquet
    // Query via Athena for historical reporting
    
    // Then detach the old PostgreSQL partition
    // jobs_2025_01 → detached, data in S3
}
```

---

## 5. Kafka Scaling

### 5.1 Partition Scaling

Kafka throughput scales linearly with partition count. If a topic becomes a bottleneck:

```bash
# Check current partition count
kafka-topics.sh --describe --topic forge.jobs.normal

# Add partitions (note: existing message ordering is preserved per key)
kafka-topics.sh --alter --topic forge.jobs.normal --partitions 96

# Rebalance partition leaders after addition
kafka-preferred-replica-election.sh
```

**Caution**: Increasing partition count changes the key-to-partition mapping for new messages. Existing in-flight messages are not affected. Plan partition changes during low-traffic windows.

### 5.2 Kafka Broker Scaling

```bash
# Add 3 new Kafka brokers to the cluster
# Then rebalance partition leadership using Cruise Control
# Cruise Control automatically rebalances replicas across brokers
```

### 5.3 Multi-Region Kafka

For disaster recovery or multi-region deployment:

```
Region A (primary): forge-kafka-us-east-1
Region B (DR):      forge-kafka-us-west-2

MirrorMaker 2 replicates:
  forge.jobs.critical  → us-west-2.forge.jobs.critical
  forge.events.*       → us-west-2.forge.events.*

Failover: promote us-west-2 topics to primary, redirect outbox relay
```

---

## 6. Redis Scaling

### 6.1 Current: Redis Cluster

6 nodes (3 masters + 3 replicas). Keys distributed via hash slots.

### 6.2 Future: Redis Striping for Hot Keys

Worker heartbeat keys and lease keys are spread across the cluster naturally (different job IDs hash to different slots). No hotspot expected.

For rate limiting keys (namespace + minute bucket), all writes for a busy namespace go to the same slot. Mitigation:

```java
// Add a suffix to distribute rate limit keys across slots
String key = "forge:ratelimit:{" + namespace + "}:" + minute + ":" + (threadId % 10);
```

Redis hash tags `{namespace}` ensure related keys are co-located for atomic operations.

---

## 7. Security Hardening Roadmap

| Item | Phase | Description |
|------|-------|-------------|
| mTLS between services | v1.1 | Mutual TLS for all service-to-service communication via Istio |
| Key rotation automation | v1.1 | API keys auto-rotate every 90 days via Vault integration |
| Payload encryption at rest | v1.2 | JSONB payload fields encrypted with envelope encryption (KMS) |
| FIPS 140-2 compliance | v2.0 | For regulated industry adoption |
| SOC 2 Type II | v2.0 | Audit-ready compliance controls |

---

## 8. Future Feature Roadmap

### v1.1 — Developer Experience

- **Job chaining workflow DSL**: `submitAfter(jobId)` and `submitAll([jobs])` to express simple fan-out/fan-in patterns
- **Forge CLI**: `forge jobs list`, `forge jobs submit`, `forge jobs cancel` — developer tool for local development and debugging
- **Local dev mode**: Run Forge locally with embedded Kafka/Redis/PostgreSQL for developer testing without a full cluster
- **SDK for Python and Go**: Expand beyond Java to serve ML and infrastructure teams

### v1.2 — Advanced Scheduling

- **Event-triggered jobs**: Subscribe to a Kafka topic or webhook to automatically trigger a job when an event arrives
- **Job dependencies**: `jobB.dependsOn(jobA)` — start jobB only when jobA completes successfully
- **Rate-limited schedules**: Limit a cron schedule to N executions per hour regardless of cron frequency
- **Calendar-aware schedules**: Skip execution on company holidays or maintenance windows

### v1.3 — Observability Enhancements

- **Job search**: Full-text search across job payloads and tags via Elasticsearch
- **Anomaly detection**: ML-based alert when job failure rate or execution time deviates from baseline
- **Cost attribution**: Per-namespace compute cost reporting (worker CPU/memory hours × job count)
- **SLA dashboard**: Per-namespace SLA tracking with breach alerts

### v2.0 — Multi-Region & Enterprise

- **Global job routing**: Submit a job globally; Forge routes to the nearest healthy worker region
- **Cross-namespace job sharing**: Team A's worker can optionally process jobs submitted by Team B (with explicit authorization)
- **Workflow DSL**: Inspired by AWS Step Functions — define multi-step workflows as DAGs with conditional branching
- **Plugin system**: Extensible pre/post-execution hooks for compliance, data governance, and cost tracking
- **BYOB (Bring Your Own Broker)**: Support for AWS SQS, Google Pub/Sub, and Azure Service Bus as alternatives to Kafka for cloud-native deployments

---

## 9. Operational Maturity Model

| Level | Capability | Forge Target |
|-------|------------|--------------|
| **L1: Manual** | Manual intervention for all failures | N/A (below target) |
| **L2: Reactive** | Alerts fire when problems occur; manual recovery | v1 launch |
| **L3: Proactive** | Automated recovery for known failure modes | v1 (heartbeat reclaim, retry engine) |
| **L4: Predictive** | Anomaly detection predicts failures before they occur | v1.3 |
| **L5: Self-healing** | System autonomously mitigates most failures without human intervention | v2.0 |

---

## 10. API Stability Commitment

```
v1 API: STABLE — breaking changes require 6-month deprecation notice

SDK versions supported:
  SDK 1.x: Supported until SDK 3.x release
  SDK 2.x: Supported until SDK 4.x release

Security patches: Applied to all supported versions immediately

Database schema: Additive changes only in minor versions;
  Removals only in major versions with migration tooling
```

---

## 11. Open Questions for Reviewer Feedback

The following design decisions are intentionally left open for review discussion:

| # | Question | Current Default | Alternatives |
|---|----------|----------------|--------------|
| 1 | Should CRITICAL priority require explicit namespace authorization, or should all namespaces access it by default? | Explicit grant required | Default allowed |
| 2 | Should the Outbox Relay be a separate microservice, or embedded in the Forge API? | Separate service | Embedded in API |
| 3 | Should job payloads be stored in PostgreSQL (JSONB) or offloaded to object storage for all jobs? | PostgreSQL for < 1MB | S3 for all |
| 4 | Should we use Avro + Schema Registry or JSON for Kafka messages? | JSON (simpler) | Avro (type-safe) |
| 5 | Should workers communicate status via REST API or via Kafka events? | REST API | Kafka events |
| 6 | Should retries be handled in the worker SDK or the control plane? | Control plane (centralized) | SDK (decentralized) |

---

## 12. Summary: What Forge Provides

```
For Business Teams:
  ✓ Submit a job in 3 lines of code
  ✓ Implement a handler in 10 lines of code
  ✓ Zero infrastructure concern

For Platform Teams:
  ✓ Centralized observability across all teams
  ✓ Quota enforcement and multi-tenancy
  ✓ Single source of truth for all async work
  ✓ Reusable infrastructure, built once

For Operations Teams:
  ✓ Full job lifecycle visibility in dashboard
  ✓ Automated recovery for common failure modes
  ✓ Runbooks for escalation scenarios
  ✓ Audit trail for all mutations

For the Business:
  ✓ Reduced engineering cost (no per-team async infra)
  ✓ Increased reliability (centralized retry, DLQ)
  ✓ Faster onboarding for new teams
  ✓ Foundation for future workflow automation
```

---

## Document End

This concludes the Forge Architecture RFC v1.0.

**Total chapters**: 16  
**Estimated implementation effort**: 8–12 weeks (2–3 engineers)  
**Review requested from**: Principal Engineers, Infrastructure Team, Security, Data Platform

**Next steps after approval**:
1. Create GitHub project with epics based on this RFC
2. Set up development environment with Testcontainers
3. Implement domain layer (no infrastructure dependencies)
4. Implement persistence layer and outbox pattern
5. Implement Kafka topology and outbox relay
6. Implement Forge SDK and first worker
7. End-to-end integration test: submit → execute → complete
8. Observability pipeline
9. Dashboard
10. Production deployment

---

*[← Back to Master Index](./RFC-0001-forge-architecture.md)*
