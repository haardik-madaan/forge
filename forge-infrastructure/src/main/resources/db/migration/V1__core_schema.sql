-- ============================================================
-- V1: Core Forge Schema
-- Creates: namespaces, jobs, job_attempts, job_outbox
-- ============================================================

-- ─── Extensions ──────────────────────────────────────────────────────────────

CREATE EXTENSION IF NOT EXISTS "pgcrypto";  -- gen_random_uuid()

-- ─── Namespaces ───────────────────────────────────────────────────────────────

CREATE TABLE namespaces (
    id                          VARCHAR(100) PRIMARY KEY,
    display_name                VARCHAR(255) NOT NULL,
    owner_team                  VARCHAR(255) NOT NULL,
    contact_email               VARCHAR(255) NOT NULL,
    status                      VARCHAR(20)  NOT NULL DEFAULT 'ACTIVE',

    -- Quota columns (flat columns for efficient querying; no JSONB needed)
    quota_max_jobs_per_min      INT          NOT NULL DEFAULT 1000,
    quota_max_concurrent        INT          NOT NULL DEFAULT 200,
    quota_max_payload_bytes     INT          NOT NULL DEFAULT 1048576,
    quota_max_retention_days    INT          NOT NULL DEFAULT 30,
    quota_max_worker_pools      INT          NOT NULL DEFAULT 10,
    quota_dlq_alert_threshold   INT          NOT NULL DEFAULT 10,

    -- Default retry policy stored as JSONB for flexibility
    default_retry_policy        JSONB        NOT NULL DEFAULT '{
        "maxAttempts": 3,
        "initialDelaySeconds": 30,
        "backoffMultiplier": 2.0,
        "maxDelaySeconds": 900,
        "jitterEnabled": true,
        "jitterFactor": 0.25,
        "retryOn": [],
        "noRetryOn": []
    }'::jsonb,

    allowed_job_types           TEXT[]       NOT NULL DEFAULT '{}',
    critical_priority_enabled   BOOLEAN      NOT NULL DEFAULT false,

    created_at                  TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at                  TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

-- ─── Jobs ─────────────────────────────────────────────────────────────────────

CREATE TABLE jobs (
    id                  UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    idempotency_key     VARCHAR(255),
    namespace_id        VARCHAR(100) NOT NULL REFERENCES namespaces(id),
    type                VARCHAR(255) NOT NULL,
    status              VARCHAR(20)  NOT NULL DEFAULT 'PENDING',
    priority            VARCHAR(20)  NOT NULL DEFAULT 'NORMAL',

    -- Payload: opaque to Forge — the handler knows its schema
    payload             JSONB        NOT NULL,

    -- Retry
    max_attempts        INT          NOT NULL DEFAULT 3,
    attempt_count       INT          NOT NULL DEFAULT 0,
    retry_policy        JSONB,                          -- NULL = use namespace default
    next_attempt_at     TIMESTAMPTZ,                    -- Set by Retry Engine

    -- Tracing & correlation
    correlation_id      VARCHAR(255),
    parent_job_id       UUID         REFERENCES jobs(id),
    schedule_id         UUID,

    -- Worker tracking (populated when status = RUNNING)
    current_worker_id   VARCHAR(255),
    current_worker_host VARCHAR(255),

    -- Timing
    scheduled_at        TIMESTAMPTZ,                    -- NULL = immediate dispatch
    started_at          TIMESTAMPTZ,                    -- First RUNNING transition
    completed_at        TIMESTAMPTZ,
    expires_at          TIMESTAMPTZ,                    -- Hard TTL

    -- Metadata
    tags                JSONB,

    created_at          TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ  NOT NULL DEFAULT NOW(),

    -- Idempotency: unique per (namespace, key) — but only when key is provided
    CONSTRAINT jobs_idempotency_unique
        UNIQUE (namespace_id, idempotency_key)
        DEFERRABLE INITIALLY IMMEDIATE
);

COMMENT ON TABLE jobs IS 'Primary aggregate table. Every submitted job has exactly one row here.';
COMMENT ON COLUMN jobs.payload IS 'Opaque JSON payload for the handler. Forge does not inspect this.';

-- Indexes on jobs
CREATE INDEX idx_jobs_namespace_status
    ON jobs (namespace_id, status, created_at DESC);

CREATE INDEX idx_jobs_scheduled
    ON jobs (scheduled_at)
    WHERE status = 'SCHEDULED';

CREATE INDEX idx_jobs_retry
    ON jobs (next_attempt_at)
    WHERE status IN ('RETRYING', 'FAILED', 'TIMED_OUT');

CREATE INDEX idx_jobs_running_worker
    ON jobs (current_worker_id)
    WHERE status = 'RUNNING';

CREATE INDEX idx_jobs_expiry
    ON jobs (expires_at)
    WHERE status NOT IN ('COMPLETED', 'DEAD', 'CANCELLED', 'EXPIRED');

CREATE INDEX idx_jobs_parent
    ON jobs (parent_job_id)
    WHERE parent_job_id IS NOT NULL;

CREATE INDEX idx_jobs_tags
    ON jobs USING GIN (tags);

-- ─── Job Attempts ─────────────────────────────────────────────────────────────

CREATE TABLE job_attempts (
    id                  UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    job_id              UUID         NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    attempt_number      INT          NOT NULL,
    worker_id           VARCHAR(255),
    worker_host         VARCHAR(255),
    status              VARCHAR(20)  NOT NULL,
    started_at          TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    completed_at        TIMESTAMPTZ,
    duration_ms         BIGINT,
    error_message       TEXT,
    error_class         VARCHAR(500),
    error_stack_trace   TEXT,
    progress_percent    INT,
    progress_message    VARCHAR(500),

    UNIQUE (job_id, attempt_number)
);

CREATE INDEX idx_attempts_job_id ON job_attempts (job_id, attempt_number DESC);

-- ─── Job Outbox ───────────────────────────────────────────────────────────────

CREATE TABLE job_outbox (
    id                      BIGSERIAL    PRIMARY KEY,
    job_id                  UUID         NOT NULL REFERENCES jobs(id),
    topic                   VARCHAR(255) NOT NULL,
    partition_key           VARCHAR(255) NOT NULL,
    payload                 JSONB        NOT NULL,
    published               BOOLEAN      NOT NULL DEFAULT false,
    published_at            TIMESTAMPTZ,
    publish_attempt_count   INT          NOT NULL DEFAULT 0,
    last_publish_error      TEXT,
    created_at              TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

COMMENT ON TABLE job_outbox IS 'Transactional outbox: bridges DB write and Kafka publication atomically.';

-- Critical index: Outbox Relay scans this to find unpublished records in FIFO order
CREATE INDEX idx_outbox_unpublished
    ON job_outbox (created_at ASC)
    WHERE published = false;
