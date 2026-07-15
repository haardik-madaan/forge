# RFC-0001 — Chapter 14: Testing Strategy

**Status:** DRAFT  
**Chapter:** 14 of 16  
**Previous:** [Deployment](./RFC-0001-ch13-deployment.md)  
**Next:** [Failure Scenarios & Recovery](./RFC-0001-ch15-failure-recovery.md)

---

## 1. Purpose

This chapter defines the complete testing strategy for Forge — unit tests, integration tests, contract tests, load tests, and chaos engineering. A production platform serving hundreds of teams must have a comprehensive test suite that catches regressions before they reach production.

---

## 2. Testing Pyramid

```
              ╔══════════════╗
              ║  Chaos Tests  ║   ← Chaos engineering, production simulation
              ║   (Manual/   ║
              ║   GameDays)  ║
              ╚══════════════╝
          ╔════════════════════╗
          ║    Load Tests       ║  ← k6, performance benchmarks
          ║    (CI nightly)     ║
          ╚════════════════════╝
      ╔═══════════════════════════╗
      ║   Integration Tests       ║  ← Testcontainers (DB, Kafka, Redis)
      ║   (CI on every PR)        ║
      ╚═══════════════════════════╝
  ╔═════════════════════════════════╗
  ║       Unit Tests                ║  ← JUnit + Mockito
  ║   (CI on every commit, fast)    ║
  ╚═════════════════════════════════╝
```

---

## 3. Unit Tests

### 3.1 Domain Layer Tests (No Spring Context)

Domain tests run in milliseconds because they have no infrastructure dependencies:

```java
class JobStateMachineTest {
    
    private final JobStateMachine stateMachine = new JobStateMachine();
    
    @Test
    void shouldTransitionFromQueuedToRunning() {
        Job job = JobTestFixtures.queuedJob();
        
        Job updated = stateMachine.transition(job, JobStatus.RUNNING, 
            TransitionContext.of("forge-sdk", "worker-123"));
        
        assertThat(updated.getStatus()).isEqualTo(JobStatus.RUNNING);
        assertThat(updated.getCurrentWorkerId()).isEqualTo("worker-123");
    }
    
    @Test
    void shouldRejectTransitionFromCompletedToRunning() {
        Job job = JobTestFixtures.completedJob();
        
        assertThatThrownBy(() -> stateMachine.transition(job, JobStatus.RUNNING, 
                TransitionContext.of("forge-sdk", "worker-123")))
            .isInstanceOf(IllegalJobStateTransitionException.class)
            .hasMessageContaining("Cannot transition job");
    }
    
    @Test
    void shouldNotRetryWhenAttemptsExhausted() {
        Job job = JobTestFixtures.failedJobWithMaxAttempts();
        
        assertThat(job.canRetry()).isFalse();
    }
}

class RetryClassifierTest {
    
    private final RetryClassifier classifier = new RetryClassifier();
    
    @Test
    void shouldMarkNonRetryableWhenHandlerDeclaredNonRetryable() {
        Job job = JobTestFixtures.failedJobWithAttempts(1);
        JobFailureDetail failure = JobFailureDetail.builder()
            .explicitlyNonRetryable(true)
            .errorClass("com.example.BusinessValidationException")
            .build();
        RetryPolicy policy = RetryPolicy.DEFAULT;
        
        RetryDecision decision = classifier.classify(job, failure, policy);
        
        assertThat(decision.shouldDead()).isTrue();
        assertThat(decision.getReason()).contains("non-retryable");
    }
    
    @Test
    void shouldComputeBackoffWithJitter() {
        RetryPolicy policy = new RetryPolicy(5, Duration.ofSeconds(30), 2.0, 
            Duration.ofMinutes(15), true, 0.25, Set.of(), Set.of());
        
        // Run 100 times to verify jitter randomness
        Set<Long> delays = new HashSet<>();
        for (int i = 0; i < 100; i++) {
            Duration delay = classifier.computeBackoffDelay(2, policy);
            delays.add(delay.toSeconds());
        }
        
        // Multiple distinct delays expected due to jitter
        assertThat(delays.size()).isGreaterThan(5);
        
        // All delays within expected range (60s ± 25%)
        delays.forEach(d -> assertThat(d).isBetween(45L, 75L));
    }
}

class RetryPolicyTest {
    
    @Test
    void shouldCapDelayAtMaxDelay() {
        RetryPolicy policy = new RetryPolicy(10, Duration.ofSeconds(1), 10.0,
            Duration.ofMinutes(5), false, 0, Set.of(), Set.of());
        
        // With multiplier=10, attempt 5 would be 1s * 10^5 = 100,000s
        // But max is 5 minutes = 300s
        Duration delay = classifier.computeBackoffDelay(5, policy);
        
        assertThat(delay).isLessThanOrEqualTo(Duration.ofMinutes(5));
    }
}
```

### 3.2 Application Layer Tests (With Mocks)

```java
@ExtendWith(MockitoExtension.class)
class SubmitJobUseCaseTest {
    
    @Mock private JobRepository jobRepository;
    @Mock private OutboxRepository outboxRepository;
    @Mock private QuotaEnforcer quotaEnforcer;
    @Mock private AuditLogger auditLogger;
    @Mock private Clock clock;
    
    @InjectMocks
    private SubmitJobUseCase submitJobUseCase;
    
    @Test
    void shouldReturnExistingJobOnIdempotentSubmit() {
        // Given
        String namespace = "ai-team";
        String idempotencyKey = "summary-doc-123";
        Job existingJob = JobTestFixtures.completedJob();
        
        when(jobRepository.findByIdempotencyKey(namespace, idempotencyKey))
            .thenReturn(Optional.of(existingJob));
        
        JobSubmitRequest request = JobSubmitRequest.builder()
            .namespace(namespace)
            .type("AI_DOCUMENT_SUMMARY")
            .idempotencyKey(idempotencyKey)
            .payload(Map.of("documentId", "doc-123"))
            .build();
        
        // When
        JobSubmitResponse response = submitJobUseCase.execute(request);
        
        // Then
        assertThat(response.getJobId()).isEqualTo(existingJob.getId());
        assertThat(response.isIdempotent()).isTrue();
        
        verify(jobRepository, never()).save(any());
        verify(outboxRepository, never()).save(any());
    }
    
    @Test
    void shouldEnforceQuotaBeforePersisting() {
        // Given
        doThrow(new QuotaExceededException("Rate limit exceeded"))
            .when(quotaEnforcer).enforce(any());
        
        // When / Then
        assertThatThrownBy(() -> submitJobUseCase.execute(anyRequest()))
            .isInstanceOf(QuotaExceededException.class);
        
        verify(jobRepository, never()).save(any());
    }
    
    @Test
    void shouldPersistJobAndOutboxInSameOperation() {
        // Given
        doNothing().when(quotaEnforcer).enforce(any());
        when(jobRepository.findByIdempotencyKey(any(), any())).thenReturn(Optional.empty());
        
        // When
        submitJobUseCase.execute(validRequest());
        
        // Then — both saves must happen
        InOrder inOrder = inOrder(jobRepository, outboxRepository);
        inOrder.verify(jobRepository).save(any(Job.class));
        inOrder.verify(outboxRepository).save(any(OutboxRecord.class));
    }
}
```

---

## 4. Integration Tests (Testcontainers)

Integration tests use real PostgreSQL, Kafka, and Redis instances in Docker containers:

```java
@SpringBootTest
@Testcontainers
@ActiveProfiles("test")
class JobLifecycleIntegrationTest {
    
    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:15")
        .withDatabaseName("forge_test")
        .withUsername("forge")
        .withPassword("test");
    
    @Container
    static KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.4.0"));
    
    @Container
    static GenericContainer<?> redis = new GenericContainer<>("redis:7-alpine")
        .withExposedPorts(6379);
    
    @DynamicPropertySource
    static void configureProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
        registry.add("spring.data.redis.host", redis::getHost);
        registry.add("spring.data.redis.port", () -> redis.getMappedPort(6379));
    }
    
    @Autowired private SubmitJobUseCase submitJobUseCase;
    @Autowired private JobRepository jobRepository;
    @Autowired private OutboxRepository outboxRepository;
    @Autowired private KafkaConsumer<String, byte[]> testKafkaConsumer;
    
    @Test
    @Transactional
    void shouldPersistJobAndOutboxAtomically() {
        // When
        JobSubmitResponse response = submitJobUseCase.execute(
            JobSubmitRequest.builder()
                .type("EMAIL_SEND")
                .namespace("test-team")
                .payload(Map.of("email", "test@example.com"))
                .build()
        );
        
        // Then — job persisted
        Job job = jobRepository.findById(response.getJobId()).orElseThrow();
        assertThat(job.getStatus()).isEqualTo(JobStatus.PENDING);
        
        // Then — outbox record created
        List<OutboxRecord> outboxRecords = outboxRepository.findByJobId(job.getId());
        assertThat(outboxRecords).hasSize(1);
        assertThat(outboxRecords.get(0).isPublished()).isFalse();
    }
    
    @Test
    void shouldPublishToKafkaAfterOutboxRelay() throws InterruptedException {
        // Given — submit a job
        JobSubmitResponse response = submitJobUseCase.execute(validRequest());
        
        // When — wait for outbox relay to process (up to 2 seconds)
        testKafkaConsumer.subscribe(List.of("forge.jobs.normal"));
        ConsumerRecords<String, byte[]> records = null;
        Instant deadline = Instant.now().plusSeconds(10);
        
        while (Instant.now().isBefore(deadline) && (records == null || records.isEmpty())) {
            records = testKafkaConsumer.poll(Duration.ofMillis(500));
        }
        
        // Then — message published to Kafka
        assertThat(records).isNotNull();
        assertThat(records.count()).isGreaterThan(0);
        
        ConsumerRecord<String, byte[]> kafkaRecord = records.iterator().next();
        JobDispatchMessage message = objectMapper.readValue(kafkaRecord.value(), JobDispatchMessage.class);
        assertThat(message.getJobId()).isEqualTo(response.getJobId());
        
        // And — outbox marked as published
        OutboxRecord outbox = outboxRepository.findByJobId(response.getJobId()).get(0);
        assertThat(outbox.isPublished()).isTrue();
    }
    
    @Test
    void shouldEnforceIdempotencyAcrossTransactions() throws InterruptedException {
        String idempotencyKey = "test-" + UUID.randomUUID();
        
        // Submit same job from two concurrent threads
        ExecutorService executor = Executors.newFixedThreadPool(2);
        List<Future<JobSubmitResponse>> futures = executor.invokeAll(List.of(
            () -> submitJobUseCase.execute(requestWithIdempotencyKey(idempotencyKey)),
            () -> submitJobUseCase.execute(requestWithIdempotencyKey(idempotencyKey))
        ));
        
        UUID jobId1 = futures.get(0).get().getJobId();
        UUID jobId2 = futures.get(1).get().getJobId();
        
        // Both should return the same job ID
        assertThat(jobId1).isEqualTo(jobId2);
        
        // Only one job should exist
        assertThat(jobRepository.countByIdempotencyKey("test-team", idempotencyKey)).isEqualTo(1);
    }
}
```

---

## 5. SDK Integration Tests

```java
@SpringBootTest
@Testcontainers
class ForgeSDKIntegrationTest {
    
    @Container
    static KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.4.0"));
    
    @Container
    static GenericContainer<?> redis = new GenericContainer<>("redis:7-alpine")
        .withExposedPorts(6379);
    
    // Mock Forge API server
    @RegisterExtension
    static WireMockExtension wireMock = WireMockExtension.newInstance()
        .options(WireMockConfiguration.wireMockConfig().dynamicPort())
        .build();
    
    @Test
    void shouldInvokeHandlerWhenJobArrives() throws InterruptedException {
        // Given — a test handler that records invocations
        CountDownLatch handlerInvoked = new CountDownLatch(1);
        AtomicReference<JobContext<?>> capturedContext = new AtomicReference<>();
        
        TestJobHandler handler = new TestJobHandler() {
            @Override
            public void execute(JobContext<TestPayload> ctx) {
                capturedContext.set(ctx);
                handlerInvoked.countDown();
            }
        };
        
        // Given — Forge API mock responds to status updates
        wireMock.stubFor(post(urlEqualTo("/v1/workers/test-worker/heartbeat"))
            .willReturn(ok()));
        wireMock.stubFor(post(urlEqualTo("/v1/jobs/test-job-123/running"))
            .willReturn(ok()));
        wireMock.stubFor(post(urlEqualTo("/v1/jobs/test-job-123/completed"))
            .willReturn(ok()));
        
        // When — publish a job to Kafka
        publishTestJobToKafka("test-job-123", "TEST_JOB", new TestPayload("hello"));
        
        // Then — handler is invoked within 5 seconds
        assertThat(handlerInvoked.await(5, TimeUnit.SECONDS)).isTrue();
        
        assertThat(capturedContext.get().getJobId()).isEqualTo(UUID.fromString("test-job-123"));
        assertThat(capturedContext.get().getPayload()).isEqualTo(new TestPayload("hello"));
        
        // Verify Forge API was notified of completion
        wireMock.verify(postRequestedFor(urlEqualTo("/v1/jobs/test-job-123/completed")));
    }
    
    @Test
    void shouldRetryOnTransientHandlerFailure() throws InterruptedException {
        CountDownLatch completedLatch = new CountDownLatch(1);
        AtomicInteger invocationCount = new AtomicInteger(0);
        
        TestJobHandler handler = ctx -> {
            if (invocationCount.incrementAndGet() < 3) {
                throw new JobExecutionException("Transient error", true);
            }
            completedLatch.countDown();  // Success on 3rd attempt
        };
        
        publishTestJobToKafka("test-job-456", "TEST_JOB", new TestPayload("retry-me"));
        
        assertThat(completedLatch.await(30, TimeUnit.SECONDS)).isTrue();
        assertThat(invocationCount.get()).isEqualTo(3);
    }
    
    @Test
    void shouldNotExecuteWhenLeaseAlreadyHeld() throws InterruptedException {
        // Pre-hold the lease in Redis
        redisTemplate.opsForValue().set("forge:lease:test-job-789", "another-worker",
            Duration.ofMinutes(5));
        
        CountDownLatch handlerInvoked = new CountDownLatch(1);
        TestJobHandler handler = ctx -> handlerInvoked.countDown();
        
        publishTestJobToKafka("test-job-789", "TEST_JOB", new TestPayload("no-lease"));
        
        // Handler should NOT be invoked (lease held by another worker)
        assertThat(handlerInvoked.await(3, TimeUnit.SECONDS)).isFalse();
    }
}
```

---

## 6. Load Tests (k6)

```javascript
// forge-load-test.js
import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter, Trend } from 'k6/metrics';

const jobSubmitTrend = new Trend('forge_job_submit_duration');
const successCounter = new Counter('forge_job_submit_success');
const failureCounter = new Counter('forge_job_submit_failure');

export const options = {
  scenarios: {
    // Ramp up to 1000 RPS over 5 minutes, hold for 10 minutes, ramp down
    steady_state: {
      executor: 'ramping-arrival-rate',
      startRate: 10,
      timeUnit: '1s',
      preAllocatedVUs: 100,
      maxVUs: 500,
      stages: [
        { duration: '5m', target: 1000 },   // Ramp up to 1000 RPS
        { duration: '10m', target: 1000 },  // Hold
        { duration: '2m', target: 0 },      // Ramp down
      ],
    },
    
    // Spike test: sudden burst of 5000 RPS for 30 seconds
    spike: {
      executor: 'constant-arrival-rate',
      rate: 5000,
      timeUnit: '1s',
      duration: '30s',
      preAllocatedVUs: 200,
      maxVUs: 1000,
      startTime: '20m',  // Start after steady state
    },
  },
  
  thresholds: {
    http_req_duration: ['p(99)<50'],          // p99 < 50ms for submit
    http_req_failed: ['rate<0.001'],          // < 0.1% error rate
    forge_job_submit_duration: ['p(99)<50'],
  },
};

const BASE_URL = __ENV.FORGE_URL || 'https://forge.staging.internal';
const API_KEY = __ENV.FORGE_API_KEY;

export default function () {
  const payload = JSON.stringify({
    type: 'EMAIL_SEND',
    namespace: 'load-test-team',
    payload: {
      email: `user-${Math.random()}@example.com`,
      template: 'welcome',
    },
    priority: 'NORMAL',
  });
  
  const start = Date.now();
  
  const response = http.post(`${BASE_URL}/v1/jobs`, payload, {
    headers: {
      'Content-Type': 'application/json',
      'X-Forge-API-Key': API_KEY,
      'X-Idempotency-Key': `load-test-${Date.now()}-${Math.random()}`,
    },
  });
  
  jobSubmitTrend.add(Date.now() - start);
  
  const success = check(response, {
    'status is 202': (r) => r.status === 202,
    'has jobId': (r) => JSON.parse(r.body).data.jobId !== undefined,
  });
  
  if (success) {
    successCounter.add(1);
  } else {
    failureCounter.add(1);
  }
  
  sleep(0.001);  // 1ms between requests per VU
}
```

### 6.1 Load Test Benchmarks (Target)

| Scenario | Throughput | p50 Latency | p99 Latency | Error Rate |
|----------|------------|-------------|-------------|------------|
| Job submission | 10,000 RPS | < 10ms | < 50ms | < 0.01% |
| Job status query | 50,000 RPS | < 5ms | < 20ms | < 0.01% |
| Full pipeline (submit → execute) | 5,000 jobs/min | N/A | < 500ms start | < 0.1% |

---

## 7. Contract Tests

Forge uses Pact for consumer-driven contract testing between the SDK and the Forge API:

```java
// In forge-worker-sdk project: define the pact
@ExtendWith(PactConsumerTestExt.class)
@PactTestFor(providerName = "forge-api", port = "8080")
class ForgeApiClientContractTest {
    
    @Pact(consumer = "forge-worker-sdk")
    public RequestResponsePact markJobRunning(PactDslWithProvider builder) {
        return builder
            .given("job 550e8400 is in QUEUED state")
            .uponReceiving("mark job as RUNNING")
            .path("/v1/jobs/550e8400-e29b-41d4-a716-446655440000/running")
            .method("POST")
            .headers("X-Forge-API-Key", "test-key")
            .body(new PactDslJsonBody()
                .stringValue("workerId", "test-worker")
                .stringValue("workerHost", "10.0.0.1"))
            .willRespondWith()
            .status(200)
            .body(new PactDslJsonBody()
                .booleanValue("success", true))
            .toPact();
    }
    
    @Test
    @PactTestFor(pactMethod = "markJobRunning")
    void shouldMarkJobRunning(MockServer mockServer) {
        ForgeApiClient client = new ForgeApiClient(mockServer.getUrl(), "test-key");
        
        assertThatNoException().isThrownBy(() ->
            client.markRunning(UUID.fromString("550e8400-e29b-41d4-a716-446655440000"), "test-worker")
        );
    }
}
```

---

## 8. Chaos Engineering

### 8.1 Chaos Scenarios (GameDay Playbook)

| Scenario | Expected Behavior | Pass Criteria |
|----------|-------------------|---------------|
| Kill 1 of 3 Forge API pods | Traffic rerouted; HPA replaces pod within 2 min | Zero errors visible to clients |
| Kill PostgreSQL primary | Patroni promotes replica; API returns 503 briefly | Recovery within 60 seconds |
| Kill all workers for namespace X | Jobs queue in Kafka; KEDA scales new workers | No job loss; execution resumes |
| Redis cluster node failure | Redis Cluster re-elects; lease acquisition briefly slower | No job executed twice |
| Kafka broker offline | Outbox relay retries; jobs safe in DB | No job loss |
| Network partition between API and Kafka | Outbox accumulates; relay resumes when partition heals | No silent job loss |
| Inject 5-second latency on DB queries | API latency increases; circuit breaker opens | System degrades gracefully, no cascading failure |
| Kill Scheduler Service leader | Follower wins election within 30s | No schedule fires more than once |

---

## 9. Test Coverage Requirements

| Layer | Minimum Coverage |
|-------|-----------------|
| Domain layer | 90% line, 100% branch for state machine |
| Application layer | 85% line |
| Infrastructure adapters | 70% line (covered by integration tests) |
| SDK | 85% line |
| API controllers | 80% line |

---

*Next: [Chapter 15 — Failure Scenarios & Recovery](./RFC-0001-ch15-failure-recovery.md)*
