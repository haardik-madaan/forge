# RFC-0001 — Chapter 11: REST API & Authentication

**Status:** DRAFT  
**Chapter:** 11 of 16  
**Previous:** [Priority Queue System](./RFC-0001-ch10-priority-queues.md)  
**Next:** [Observability](./RFC-0001-ch12-observability.md)

---

## 1. Purpose

This chapter defines the complete Forge REST API — every endpoint, request/response schema, status codes, authentication model, authorization scopes, and versioning strategy.

The API is the public contract of Forge. Once published, it must not break consuming teams without a deprecation period.

---

## 2. Design Principles

| Principle | Implementation |
|-----------|----------------|
| **Consistency** | All responses follow the same envelope structure |
| **Versioning** | All endpoints are versioned under `/v1/`, `/v2/` prefixes |
| **Idempotency** | `X-Idempotency-Key` header for all mutating operations |
| **Pagination** | All list endpoints support cursor-based pagination |
| **Error clarity** | Errors include machine-readable codes and human-readable messages |
| **HATEOAS (optional)** | Key responses include relevant action links |

---

## 3. Authentication Model

### 3.1 API Key Authentication

Forge uses API key authentication for programmatic access (SDKs, CI/CD):

```
Request:
GET /v1/jobs/{id}
X-Forge-API-Key: forge_live_7g3Kp9mN2xQrYjWs...

How it works:
1. Forge extracts the key from header
2. Hashes it with SHA-256
3. Looks up the hash in api_keys table
4. Validates: not revoked, not expired, namespace matches, required scope exists
5. Sets SecurityContext with namespace and scopes
```

API Key format: `forge_{environment}_{random-url-safe-base64-32-chars}`
- `forge_live_...` for production
- `forge_test_...` for staging/test

Keys are **never stored in plaintext**. Only the SHA-256 hash is stored. When a key is created, the full key is shown **once** to the user.

### 3.2 JWT Authentication (Dashboard)

For the Forge Dashboard (human users), Forge accepts JWTs issued by the company's IdP (Okta, Google, etc.):

```java
@Configuration
@EnableWebSecurity
public class ForgeSecurityConfig {
    
    @Bean
    public SecurityFilterChain filterChain(HttpSecurity http) throws Exception {
        return http
            .csrf(csrf -> csrf.disable())  // Stateless API; CSRF not applicable
            .sessionManagement(sm -> sm.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
            .authorizeHttpRequests(auth -> auth
                .requestMatchers("/actuator/health", "/actuator/info").permitAll()
                .requestMatchers("/v1/**").authenticated()
                .anyRequest().denyAll()
            )
            .addFilterBefore(new ApiKeyAuthFilter(apiKeyValidator), UsernamePasswordAuthenticationFilter.class)
            .oauth2ResourceServer(oauth2 -> oauth2.jwt())  // For Dashboard JWT auth
            .build();
    }
}
```

---

## 4. Authorization Scopes

| Scope | Description |
|-------|-------------|
| `jobs:submit` | Submit new jobs |
| `jobs:read` | Read job status and details |
| `jobs:cancel` | Cancel queued or running jobs |
| `jobs:dlq:read` | Read DLQ entries for namespace |
| `jobs:dlq:replay` | Trigger DLQ replay |
| `schedules:read` | Read schedules |
| `schedules:write` | Create/update/delete schedules |
| `workers:read` | View worker registry |
| `admin:namespaces` | Create and manage namespaces (platform team only) |
| `admin:api-keys` | Create and revoke API keys for namespace |

---

## 5. Standard Response Envelope

### Success Response
```json
{
  "success": true,
  "data": { ... },
  "meta": {
    "requestId": "req-abc123",
    "timestamp": "2026-07-11T10:00:00.123Z",
    "apiVersion": "v1"
  }
}
```

### Error Response
```json
{
  "success": false,
  "error": {
    "code": "JOB_NOT_FOUND",
    "message": "Job with ID 550e8400-... was not found in namespace ai-team",
    "details": { },
    "requestId": "req-abc123",
    "timestamp": "2026-07-11T10:00:00.123Z"
  }
}
```

### Paginated List Response
```json
{
  "success": true,
  "data": {
    "items": [ ... ],
    "pagination": {
      "total": 1543,
      "page": 0,
      "size": 20,
      "nextCursor": "eyJpZCI6IjU1MGU4...",
      "hasMore": true
    }
  }
}
```

---

## 6. Complete API Reference

### 6.1 Job Endpoints

```
╔══════════════════════════════════════════════════════════╗
║                    JOB OPERATIONS                        ║
╚══════════════════════════════════════════════════════════╝

━━━ Submit a Job ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
POST /v1/jobs
Scope: jobs:submit

Headers:
  X-Forge-API-Key: {key}
  X-Idempotency-Key: {client-generated-key}  (optional)

Request Body:
{
  "type": "AI_DOCUMENT_SUMMARY",
  "namespace": "ai-team",
  "payload": {
    "documentId": "doc-123",
    "language": "en"
  },
  "priority": "HIGH",                       // CRITICAL|HIGH|NORMAL|LOW (default: NORMAL)
  "maxAttempts": 5,                         // Override namespace default
  "scheduledAt": "2026-07-12T09:00:00Z",   // Optional: delay execution
  "expiresAt": "2026-07-12T18:00:00Z",     // Optional: TTL
  "tags": {
    "tenantId": "acme-corp",
    "source": "upload-webhook"
  },
  "retryPolicy": {                          // Optional: override namespace default
    "initialDelaySeconds": 60,
    "backoffMultiplier": 3.0,
    "maxDelaySeconds": 1800
  },
  "correlationId": "trace-abc123"           // Optional: for distributed tracing
}

Response 202 Accepted:
{
  "success": true,
  "data": {
    "jobId": "550e8400-e29b-41d4-a716-446655440000",
    "status": "PENDING",
    "priority": "HIGH",
    "createdAt": "2026-07-11T10:00:00.123Z",
    "estimatedStartTime": null
  }
}

Response 200 OK (idempotent — job already exists):
{
  "success": true,
  "data": {
    "jobId": "550e8400-e29b-41d4-a716-446655440000",
    "status": "COMPLETED",
    "idempotent": true
  }
}

Errors:
  400 Bad Request          — Invalid request body or job type
  401 Unauthorized         — Missing or invalid API key
  403 Forbidden            — API key lacks jobs:submit scope, or CRITICAL requires grant
  413 Payload Too Large     — Payload exceeds namespace quota
  422 Unprocessable Entity  — Job type not registered in namespace
  429 Too Many Requests     — Rate limit exceeded
  503 Service Unavailable   — Forge API temporarily unavailable

━━━ Get Job Details ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
GET /v1/jobs/{jobId}
Scope: jobs:read

Response 200 OK:
{
  "success": true,
  "data": {
    "jobId": "550e8400-e29b-41d4-a716-446655440000",
    "namespace": "ai-team",
    "type": "AI_DOCUMENT_SUMMARY",
    "status": "RUNNING",
    "priority": "HIGH",
    "attemptCount": 2,
    "maxAttempts": 5,
    "correlationId": "trace-abc123",
    "tags": { "tenantId": "acme-corp" },
    "currentWorker": {
      "workerId": "ai-worker-7d9f2b",
      "host": "10.0.1.47",
      "startedAt": "2026-07-11T10:00:00.500Z"
    },
    "progress": {
      "percent": 45,
      "message": "AI inference in progress",
      "reportedAt": "2026-07-11T10:00:02.100Z"
    },
    "attempts": [
      {
        "attemptNumber": 1,
        "status": "FAILED",
        "startedAt": "2026-07-11T09:50:00Z",
        "completedAt": "2026-07-11T09:50:01Z",
        "errorMessage": "AI model unavailable",
        "errorClass": "ModelUnavailableException"
      },
      {
        "attemptNumber": 2,
        "status": "RUNNING",
        "startedAt": "2026-07-11T10:00:00.500Z"
      }
    ],
    "createdAt": "2026-07-11T09:49:00Z",
    "updatedAt": "2026-07-11T10:00:00.500Z",
    "expiresAt": "2026-07-12T09:49:00Z"
  }
}

━━━ List Jobs ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
GET /v1/jobs
Scope: jobs:read

Query Parameters:
  namespace=ai-team             (required unless admin)
  status=RUNNING,PENDING        (comma-separated, optional)
  type=AI_DOCUMENT_SUMMARY      (optional)
  priority=HIGH,CRITICAL        (optional)
  tag.tenantId=acme-corp        (optional tag filter)
  createdAfter=2026-07-11T00:00:00Z  (optional)
  createdBefore=2026-07-11T23:59:59Z (optional)
  page=0&size=20                (pagination)
  sort=createdAt:desc           (optional)

━━━ Cancel a Job ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
POST /v1/jobs/{jobId}/cancel
Scope: jobs:cancel

Request Body:
{
  "reason": "User requested cancellation"
}

Response 202 Accepted (cancellation initiated):
{
  "success": true,
  "data": {
    "jobId": "550e8400-...",
    "previousStatus": "RUNNING",
    "requestedStatus": "CANCELLED",
    "note": "Cancellation signal sent. Worker will acknowledge within heartbeat interval."
  }
}

━━━ Pause / Resume a Job ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
POST /v1/jobs/{jobId}/pause
POST /v1/jobs/{jobId}/resume

━━━ Retry a Failed Job (manual) ━━━━━━━━━━━━━━━━━━━━━━━
POST /v1/jobs/{jobId}/retry
Scope: jobs:submit

Request Body:
{
  "resetAttemptCount": false,    // If true, restart from attempt 1
  "priority": "CRITICAL"         // Optional: escalate priority
}

━━━ Get Job Events (lifecycle history) ━━━━━━━━━━━━━━━━
GET /v1/jobs/{jobId}/events
Scope: jobs:read

Response includes all state transitions with timestamps and actor information.
```

### 6.2 Schedule Endpoints

```
POST   /v1/schedules                          Create schedule
GET    /v1/schedules                          List schedules (with filters)
GET    /v1/schedules/{id}                     Get schedule details
PATCH  /v1/schedules/{id}                     Update schedule
DELETE /v1/schedules/{id}                     Delete schedule
PUT    /v1/schedules/{id}/pause               Pause schedule
PUT    /v1/schedules/{id}/resume              Resume schedule
POST   /v1/schedules/{id}/trigger             Manual trigger
GET    /v1/schedules/{id}/history             Execution history
```

### 6.3 Worker Endpoints

```
POST   /v1/workers/register                   Register worker (SDK)
DELETE /v1/workers/{id}                       Deregister worker (SDK)
POST   /v1/workers/{id}/heartbeat             Send heartbeat (SDK)
PUT    /v1/workers/{id}/drain                 Drain worker (ops)
GET    /v1/workers                            List workers (dashboard)
GET    /v1/workers/{id}                       Get worker details
```

### 6.4 DLQ Endpoints

```
GET    /v1/dlq                                List DLQ entries
GET    /v1/dlq/{id}                           Get DLQ entry details
POST   /v1/dlq/{id}/replay                    Replay DLQ entry
POST   /v1/dlq/{id}/discard                   Discard DLQ entry
POST   /v1/dlq/replay/bulk                    Bulk replay
```

### 6.5 Namespace Endpoints (Admin)

```
POST   /v1/admin/namespaces                   Create namespace
GET    /v1/admin/namespaces                   List namespaces
GET    /v1/admin/namespaces/{id}              Get namespace
PATCH  /v1/admin/namespaces/{id}              Update namespace (quota, etc.)
PUT    /v1/admin/namespaces/{id}/suspend      Suspend namespace
PUT    /v1/admin/namespaces/{id}/activate     Activate namespace
```

### 6.6 API Key Endpoints

```
POST   /v1/namespaces/{ns}/api-keys           Create API key
GET    /v1/namespaces/{ns}/api-keys           List API keys
DELETE /v1/namespaces/{ns}/api-keys/{id}      Revoke API key
```

---

## 7. Error Code Registry

| HTTP Status | Error Code | Description |
|-------------|------------|-------------|
| 400 | `INVALID_REQUEST` | Malformed request body |
| 400 | `INVALID_JOB_TYPE` | Job type not recognized for namespace |
| 400 | `INVALID_CRON_EXPRESSION` | Unparseable cron expression |
| 400 | `INVALID_STATE_TRANSITION` | Cannot perform action on job in current state |
| 401 | `MISSING_API_KEY` | No API key provided |
| 401 | `INVALID_API_KEY` | Key not found or revoked |
| 401 | `EXPIRED_API_KEY` | Key has expired |
| 403 | `INSUFFICIENT_SCOPE` | API key lacks required scope |
| 403 | `NAMESPACE_MISMATCH` | Key does not belong to this namespace |
| 403 | `CRITICAL_NOT_AUTHORIZED` | Namespace not authorized for CRITICAL priority |
| 403 | `NAMESPACE_SUSPENDED` | Namespace is suspended |
| 404 | `JOB_NOT_FOUND` | Job ID not found |
| 404 | `SCHEDULE_NOT_FOUND` | Schedule not found |
| 404 | `WORKER_NOT_FOUND` | Worker not registered |
| 409 | `JOB_ALREADY_TERMINAL` | Cannot modify a COMPLETED/DEAD/CANCELLED job |
| 413 | `PAYLOAD_TOO_LARGE` | Payload exceeds namespace quota |
| 422 | `IDEMPOTENCY_CONFLICT` | Same idempotency key used with different parameters |
| 429 | `RATE_LIMIT_EXCEEDED` | Too many requests from this namespace |
| 429 | `CONCURRENCY_LIMIT_EXCEEDED` | Too many concurrent jobs |
| 503 | `SERVICE_UNAVAILABLE` | Forge temporarily unavailable |

---

## 8. Versioning Strategy

```
Current: v1
Next: v2 (when breaking changes are needed)

Breaking change definition:
- Removing a field from a response
- Changing a field's type or semantics
- Removing an endpoint
- Changing authentication behavior
- Changing error code semantics

Non-breaking (backward compatible):
- Adding new optional fields to requests
- Adding new fields to responses
- Adding new endpoints
- Adding new error codes

Migration path:
1. New behavior available in v2 (opt-in)
2. v1 deprecated with 6-month notice
3. v1 returns Deprecation headers pointing to v2
4. v1 sunset after 6 months
5. v1 endpoints return 410 Gone
```

---

## 9. Rate Limiting Implementation

```java
@Component
public class RateLimitInterceptor implements HandlerInterceptor {
    
    @Override
    public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler) {
        ForgePrincipal principal = SecurityContextHolder.getContext()
            .getAuthentication().getPrincipal();
        
        Namespace namespace = namespaceRepository.findById(principal.getNamespace()).orElseThrow();
        
        // Sliding window counter in Redis
        String key = "forge:ratelimit:api:" + principal.getNamespace() + ":" + 
            System.currentTimeMillis() / 1000;  // Per-second bucket
        
        Long count = redisTemplate.opsForValue().increment(key);
        redisTemplate.expire(key, Duration.ofSeconds(2));
        
        int limit = namespace.getQuota().getMaxApiRequestsPerSecond();
        
        if (count > limit) {
            response.setStatus(429);
            response.setHeader("X-RateLimit-Limit", String.valueOf(limit));
            response.setHeader("X-RateLimit-Remaining", "0");
            response.setHeader("X-RateLimit-Reset", String.valueOf(System.currentTimeMillis() / 1000 + 1));
            response.setHeader("Retry-After", "1");
            return false;
        }
        
        response.setHeader("X-RateLimit-Limit", String.valueOf(limit));
        response.setHeader("X-RateLimit-Remaining", String.valueOf(limit - count));
        return true;
    }
}
```

---

## 10. Request Tracing

Every request is assigned a unique `requestId` and correlated with OpenTelemetry:

```java
@Component
public class RequestTracingFilter extends OncePerRequestFilter {
    
    @Override
    protected void doFilterInternal(HttpServletRequest request, 
                                    HttpServletResponse response,
                                    FilterChain filterChain) throws IOException, ServletException {
        
        // Accept trace context from upstream (W3C Trace Context)
        String traceParent = request.getHeader("traceparent");
        
        Span span = tracer.spanBuilder("forge.api." + request.getMethod().toLowerCase())
            .setSpanKind(SpanKind.SERVER)
            .startSpan();
        
        String requestId = "req-" + UUID.randomUUID().toString().substring(0, 8);
        span.setAttribute("forge.request_id", requestId);
        span.setAttribute("forge.namespace", extractNamespace(request));
        
        response.setHeader("X-Forge-Request-Id", requestId);
        response.setHeader("X-Forge-API-Version", "v1");
        
        MDC.put("requestId", requestId);
        
        try (Scope scope = span.makeCurrent()) {
            filterChain.doFilter(request, response);
        } finally {
            span.end();
            MDC.clear();
        }
    }
}
```

---

*Next: [Chapter 12 — Observability: Metrics, Tracing & Logging](./RFC-0001-ch12-observability.md)*
