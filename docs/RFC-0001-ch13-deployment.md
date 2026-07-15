# RFC-0001 — Chapter 13: Deployment & Kubernetes Architecture

**Status:** DRAFT  
**Chapter:** 13 of 16  
**Previous:** [Observability](./RFC-0001-ch12-observability.md)  
**Next:** [Testing Strategy](./RFC-0001-ch14-testing.md)

---

## 1. Purpose

This chapter defines the complete Kubernetes deployment topology for Forge — how each component is packaged, deployed, scaled, and managed in a production cluster.

---

## 2. Cluster Architecture

```
┌──────────────────────────────────────────────────────────────────────┐
│                      Kubernetes Cluster                               │
│                                                                       │
│  ┌─────────────────────────────────────────────────────────────────┐ │
│  │                    Namespace: forge-control-plane                │ │
│  │                                                                  │ │
│  │  forge-api          (Deployment, 3–20 replicas, HPA)            │ │
│  │  forge-outbox-relay (Deployment, 1–5 replicas)                  │ │
│  │  forge-scheduler    (Deployment, 2 replicas, leader election)   │ │
│  │  forge-retry-engine (Deployment, 2–10 replicas)                 │ │
│  │  forge-heartbeat-monitor (Deployment, 2 replicas, leader elect) │ │
│  │  forge-dlq-manager  (Deployment, 1–3 replicas)                  │ │
│  │                                                                  │ │
│  │  postgresql         (StatefulSet, via Postgres Operator)         │ │
│  │  redis              (StatefulSet, Redis Cluster via Redis Op.)   │ │
│  └─────────────────────────────────────────────────────────────────┘ │
│                                                                       │
│  ┌─────────────────────────────────────────────────────────────────┐ │
│  │                    Namespace: forge-workers                      │ │
│  │                                                                  │ │
│  │  ai-worker-deployment      (Deployment, 2–50 replicas, KEDA)    │ │
│  │  payments-worker-deployment (Deployment, 3–30 replicas, KEDA)   │ │
│  │  notifications-worker      (Deployment, 2–100 replicas, KEDA)   │ │
│  │  ...                                                             │ │
│  └─────────────────────────────────────────────────────────────────┘ │
│                                                                       │
│  ┌─────────────────────────────────────────────────────────────────┐ │
│  │                   Namespace: forge-observability                 │ │
│  │                                                                  │ │
│  │  prometheus         (StatefulSet)                                │ │
│  │  grafana            (Deployment)                                 │ │
│  │  jaeger             (Deployment)                                 │ │
│  └─────────────────────────────────────────────────────────────────┘ │
│                                                                       │
│  ┌─────────────────────────────────────────────────────────────────┐ │
│  │                   Namespace: kafka                               │ │
│  │  kafka              (StatefulSet, Strimzi Kafka Operator)        │ │
│  │  zookeeper          (StatefulSet, if pre-KRaft)                 │ │
│  └─────────────────────────────────────────────────────────────────┘ │
└──────────────────────────────────────────────────────────────────────┘
```

---

## 3. Forge API Deployment

```yaml
# forge-api-deployment.yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: forge-api
  namespace: forge-control-plane
  labels:
    app: forge-api
    component: control-plane
    version: "1.3.0"
spec:
  replicas: 3  # Managed by HPA
  selector:
    matchLabels:
      app: forge-api
  template:
    metadata:
      labels:
        app: forge-api
      annotations:
        prometheus.io/scrape: "true"
        prometheus.io/port: "8080"
        prometheus.io/path: "/actuator/prometheus"
    spec:
      serviceAccountName: forge-api-sa
      terminationGracePeriodSeconds: 60
      
      containers:
      - name: forge-api
        image: forge/forge-api:1.3.0
        ports:
        - containerPort: 8080
          name: http
        
        env:
        - name: SPRING_PROFILES_ACTIVE
          value: "production"
        - name: POD_NAME
          valueFrom:
            fieldRef:
              fieldPath: metadata.name
        - name: DB_URL
          valueFrom:
            secretKeyRef:
              name: forge-db-secret
              key: url
        - name: DB_PASSWORD
          valueFrom:
            secretKeyRef:
              name: forge-db-secret
              key: password
        - name: REDIS_URL
          valueFrom:
            secretKeyRef:
              name: forge-redis-secret
              key: url
        - name: KAFKA_BOOTSTRAP_SERVERS
          valueFrom:
            configMapKeyRef:
              name: forge-config
              key: kafka.bootstrap-servers
        
        resources:
          requests:
            cpu: "500m"
            memory: "512Mi"
          limits:
            cpu: "2000m"
            memory: "1Gi"
        
        livenessProbe:
          httpGet:
            path: /actuator/health/liveness
            port: 8080
          initialDelaySeconds: 30
          periodSeconds: 10
          failureThreshold: 3
        
        readinessProbe:
          httpGet:
            path: /actuator/health/readiness
            port: 8080
          initialDelaySeconds: 20
          periodSeconds: 5
          failureThreshold: 3
        
        lifecycle:
          preStop:
            exec:
              # Graceful shutdown: wait for in-flight requests
              command: ["/bin/sh", "-c", "sleep 10"]
      
      topologySpreadConstraints:
      - maxSkew: 1
        topologyKey: kubernetes.io/hostname
        whenUnsatisfiable: DoNotSchedule
        labelSelector:
          matchLabels:
            app: forge-api

---
# Horizontal Pod Autoscaler for Forge API
apiVersion: autoscaling/v2
kind: HorizontalPodAutoscaler
metadata:
  name: forge-api-hpa
  namespace: forge-control-plane
spec:
  scaleTargetRef:
    apiVersion: apps/v1
    kind: Deployment
    name: forge-api
  minReplicas: 3
  maxReplicas: 20
  metrics:
  - type: Resource
    resource:
      name: cpu
      target:
        type: Utilization
        averageUtilization: 60
  - type: Resource
    resource:
      name: memory
      target:
        type: AverageValue
        averageValue: 800Mi
  behavior:
    scaleDown:
      stabilizationWindowSeconds: 300  # Wait 5 min before scaling down
    scaleUp:
      stabilizationWindowSeconds: 60

---
# Service
apiVersion: v1
kind: Service
metadata:
  name: forge-api
  namespace: forge-control-plane
spec:
  selector:
    app: forge-api
  ports:
  - name: http
    port: 80
    targetPort: 8080
  type: ClusterIP

---
# Ingress
apiVersion: networking.k8s.io/v1
kind: Ingress
metadata:
  name: forge-api-ingress
  namespace: forge-control-plane
  annotations:
    nginx.ingress.kubernetes.io/rate-limit: "1000"
    nginx.ingress.kubernetes.io/ssl-redirect: "true"
spec:
  tls:
  - hosts:
    - forge.internal.company.com
    secretName: forge-tls-secret
  rules:
  - host: forge.internal.company.com
    http:
      paths:
      - path: /
        pathType: Prefix
        backend:
          service:
            name: forge-api
            port:
              number: 80
```

---

## 4. Forge Scheduler (Active-Passive)

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: forge-scheduler
  namespace: forge-control-plane
spec:
  replicas: 2  # Both run, but only leader fires schedules
  template:
    spec:
      containers:
      - name: forge-scheduler
        image: forge/forge-scheduler:1.3.0
        resources:
          requests:
            cpu: "100m"
            memory: "256Mi"
          limits:
            cpu: "500m"
            memory: "512Mi"
        env:
        - name: FORGE_SCHEDULER_LEADER_ELECTION_ENABLED
          value: "true"
        - name: FORGE_SCHEDULER_LEADER_LEASE_DURATION_MS
          value: "30000"
        - name: FORGE_SCHEDULER_POLL_INTERVAL_MS
          value: "1000"
```

---

## 5. Worker Deployment (Consumer Team Responsibility)

Workers are deployed by consuming teams in the `forge-workers` namespace. The Forge platform team provides Helm charts that teams customize:

```yaml
# values.yaml (AI Team's worker customization)
# helm install ai-worker forge/forge-worker -f values.yaml

worker:
  name: ai-worker
  namespace: ai-team
  image:
    repository: ai-team/ai-worker
    tag: "3.2.1"
  
  replicas:
    min: 2
    max: 50
  
  resources:
    requests:
      cpu: "1000m"
      memory: "2Gi"    # AI workers need more memory
    limits:
      cpu: "4000m"
      memory: "8Gi"
  
  forge:
    apiUrl: https://forge.internal.company.com
    apiKeySecret: ai-team-forge-api-key
    workerPool: ai-worker-pool
    concurrency: 4
    priorityThreads:
      critical: 2
      high: 1
      normal: 1
      low: 0            # AI team doesn't handle LOW priority jobs
  
  scaling:
    kafka:
      critical:
        lagThreshold: 5
      high:
        lagThreshold: 20
      normal:
        lagThreshold: 100
  
  nodeSelector:
    node-type: gpu     # AI workers prefer GPU nodes
  
  tolerations:
  - key: "nvidia.com/gpu"
    operator: "Exists"
    effect: "NoSchedule"
```

---

## 6. PostgreSQL (Patroni / CloudnativePG)

```yaml
# PostgreSQL Cluster via CloudnativePG Operator
apiVersion: postgresql.cnpg.io/v1
kind: Cluster
metadata:
  name: forge-postgresql
  namespace: forge-control-plane
spec:
  instances: 3           # 1 primary + 2 replicas
  primaryUpdateStrategy: unsupervised
  
  postgresql:
    parameters:
      max_connections: "200"
      shared_buffers: "2GB"
      effective_cache_size: "6GB"
      maintenance_work_mem: "512MB"
      checkpoint_completion_target: "0.9"
      wal_buffers: "64MB"
      default_statistics_target: "100"
      random_page_cost: "1.1"
      effective_io_concurrency: "200"
      work_mem: "64MB"
      min_wal_size: "1GB"
      max_wal_size: "4GB"
      max_worker_processes: "8"
      max_parallel_workers_per_gather: "4"
      max_parallel_workers: "8"
      max_parallel_maintenance_workers: "4"
      log_min_duration_statement: "1000"   # Log queries > 1s
      
  storage:
    size: 500Gi
    storageClass: fast-ssd
  
  backup:
    retentionPolicy: "30d"
    barmanObjectStore:
      destinationPath: "s3://forge-backups/postgresql"
      endpointURL: "https://s3.internal"
      s3Credentials:
        accessKeyId:
          name: forge-s3-credentials
          key: ACCESS_KEY_ID
        secretAccessKey:
          name: forge-s3-credentials
          key: SECRET_ACCESS_KEY
      wal:
        compression: gzip
```

---

## 7. Redis Cluster

```yaml
# Redis Cluster via Redis Operator
apiVersion: redis.redis.opstreelabs.in/v1beta1
kind: RedisCluster
metadata:
  name: forge-redis
  namespace: forge-control-plane
spec:
  clusterSize: 3          # 3 masters + 3 replicas
  clusterVersion: v7
  persistenceEnabled: false  # Redis is ephemeral cache — no AOF
  resources:
    requests:
      cpu: "200m"
      memory: "512Mi"
    limits:
      cpu: "1000m"
      memory: "2Gi"
  storage:
    volumeClaimTemplate:
      spec:
        accessModes: ["ReadWriteOnce"]
        resources:
          requests:
            storage: 10Gi
```

---

## 8. Kafka (Strimzi Operator)

```yaml
apiVersion: kafka.strimzi.io/v1beta2
kind: Kafka
metadata:
  name: forge-kafka
  namespace: kafka
spec:
  kafka:
    version: 3.6.0
    replicas: 3
    config:
      default.replication.factor: 3
      min.insync.replicas: 2
      offsets.topic.replication.factor: 3
      transaction.state.log.replication.factor: 3
      transaction.state.log.min.isr: 2
      log.message.format.version: "3.6"
      inter.broker.protocol.version: "3.6"
      auto.create.topics.enable: "false"     # Forge creates topics explicitly
      log.retention.hours: 168              # 7 days default
      log.segment.bytes: 1073741824        # 1GB segments
      compression.type: lz4
    storage:
      type: persistent-claim
      size: 500Gi
      class: fast-ssd
    resources:
      requests:
        cpu: "2000m"
        memory: "4Gi"
      limits:
        cpu: "4000m"
        memory: "8Gi"
    
    # JVM heap (50% of container memory)
    jvmOptions:
      -Xms: 2048m
      -Xmx: 2048m
      gcLoggingEnabled: true
  
  zookeeper:
    replicas: 3
    storage:
      type: persistent-claim
      size: 50Gi
  
  entityOperator:
    topicOperator: {}     # Manages KafkaTopic CRDs
    userOperator: {}      # Manages KafkaUser CRDs
```

```yaml
# Kafka topics created declaratively via Strimzi KafkaTopic CRDs
apiVersion: kafka.strimzi.io/v1beta2
kind: KafkaTopic
metadata:
  name: forge-jobs-critical
  namespace: kafka
  labels:
    strimzi.io/cluster: forge-kafka
spec:
  partitions: 12
  replicas: 3
  config:
    retention.ms: "172800000"     # 48h
    min.insync.replicas: "2"
    compression.type: lz4
    unclean.leader.election.enable: "false"
```

---

## 9. Network Policies

```yaml
# Only forge-api can write to PostgreSQL
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: postgresql-ingress
  namespace: forge-control-plane
spec:
  podSelector:
    matchLabels:
      app: postgresql
  ingress:
  - from:
    - podSelector:
        matchLabels:
          forge-db-access: "true"   # Label required on all pods that need DB
    ports:
    - protocol: TCP
      port: 5432

---
# Workers cannot directly access PostgreSQL (must go through Forge API)
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: workers-egress
  namespace: forge-workers
spec:
  podSelector: {}    # All pods in forge-workers namespace
  policyTypes:
  - Egress
  egress:
  - to:
    - namespaceSelector:
        matchLabels:
          name: kafka        # Workers can reach Kafka
    - namespaceSelector:
        matchLabels:
          name: forge-control-plane    # Workers can reach Forge API
  # Workers CANNOT reach PostgreSQL or Redis directly
```

---

## 10. Rolling Update Strategy

```yaml
spec:
  strategy:
    type: RollingUpdate
    rollingUpdate:
      maxSurge: 1           # One extra pod during update
      maxUnavailable: 0     # Never reduce capacity below desired
```

For the Forge SDK-based workers, the graceful shutdown hook ensures in-flight jobs complete before the pod terminates:

```
Rolling update sequence:
1. Kubernetes sends SIGTERM to old pod
2. Forge SDK receives SIGTERM → calls drain()
3. SDK stops accepting new Kafka messages
4. SDK waits for in-flight jobs to complete (max 5 min)
5. SDK calls deregister() → worker removed from registry
6. Pod terminates cleanly
7. New pod starts → registers → begins processing
```

---

## 11. ConfigMaps and Secrets

```yaml
# forge-config ConfigMap
apiVersion: v1
kind: ConfigMap
metadata:
  name: forge-config
  namespace: forge-control-plane
data:
  kafka.bootstrap-servers: "forge-kafka-kafka-brokers.kafka:9092"
  forge.cluster-name: "prod-us-east-1"
  forge.outbox.poll-interval-ms: "100"
  forge.heartbeat.timeout-seconds: "60"
  forge.scheduler.poll-interval-ms: "1000"

---
# Secrets (managed by Vault or Kubernetes Secrets)
# Never commit secrets to Git — use external secret operators
apiVersion: external-secrets.io/v1beta1
kind: ExternalSecret
metadata:
  name: forge-db-secret
spec:
  secretStoreRef:
    name: vault-backend
    kind: SecretStore
  target:
    name: forge-db-secret
  data:
  - secretKey: url
    remoteRef:
      key: forge/production/database
      property: url
  - secretKey: password
    remoteRef:
      key: forge/production/database
      property: password
```

---

*Next: [Chapter 14 — Testing Strategy](./RFC-0001-ch14-testing.md)*
