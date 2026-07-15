-- ============================================================
-- V2: Workers, Schedules, DLQ, API Keys, Audit Log
-- ============================================================

-- ─── Workers ──────────────────────────────────────────────────────────────────

CREATE TABLE workers (
    id                  VARCHAR(255) PRIMARY KEY,      -- "{pool}-{podName}"
    namespace_id        VARCHAR(100) NOT NULL REFERENCES namespaces(id),
    worker_pool         VARCHAR(255) NOT NULL,
    host                VARCHAR(255) NOT NULL,
    port                INT          NOT NULL DEFAULT 8080,
    status              VARCHAR(20)  NOT NULL DEFAULT 'ONLINE',
    handled_job_types   TEXT[]       NOT NULL DEFAULT '{}',
    sdk_version         VARCHAR(50),
    active_job_count    INT          NOT NULL DEFAULT 0,
    registered_at       TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    last_heartbeat_at   TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    deregistered_at     TIMESTAMPTZ
);

COMMENT ON TABLE workers IS 'Registry of all connected worker pods.';

CREATE INDEX idx_workers_namespace_status
    ON workers (namespace_id, status);

CREATE INDEX idx_workers_heartbeat
    ON workers (last_heartbeat_at)
    WHERE status IN ('ONLINE', 'DEGRADED');

-- ─── Schedules ────────────────────────────────────────────────────────────────

CREATE TABLE schedules (
    id                      UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    namespace_id            VARCHAR(100) NOT NULL REFERENCES namespaces(id),
    name                    VARCHAR(255) NOT NULL,
    description             TEXT,
    job_type                VARCHAR(255) NOT NULL,
    job_payload_template    JSONB        NOT NULL,
    job_priority            VARCHAR(20)  NOT NULL DEFAULT 'NORMAL',
    cron_expression         VARCHAR(100) NOT NULL,
    timezone                VARCHAR(100) NOT NULL DEFAULT 'UTC',
    enabled                 BOOLEAN      NOT NULL DEFAULT true,
    max_attempts            INT          NOT NULL DEFAULT 3,

    -- Missed execution policy: SKIP | FIRE_ONCE | FIRE_ALL
    missed_policy           VARCHAR(20)  NOT NULL DEFAULT 'SKIP',

    last_fire_at            TIMESTAMPTZ,
    next_fire_at            TIMESTAMPTZ,
    last_job_id             UUID         REFERENCES jobs(id),

    created_at              TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at              TIMESTAMPTZ  NOT NULL DEFAULT NOW(),

    UNIQUE (namespace_id, name)
);

CREATE INDEX idx_schedules_next_fire
    ON schedules (next_fire_at)
    WHERE enabled = true;

-- ─── DLQ Entries ──────────────────────────────────────────────────────────────

CREATE TABLE dlq_entries (
    id                  UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    job_id              UUID         NOT NULL REFERENCES jobs(id),
    namespace_id        VARCHAR(100) NOT NULL REFERENCES namespaces(id),
    job_type            VARCHAR(255) NOT NULL,
    priority            VARCHAR(20)  NOT NULL,
    payload             JSONB        NOT NULL,
    final_error_message TEXT,
    final_error_class   VARCHAR(500),
    attempt_count       INT          NOT NULL,
    status              VARCHAR(20)  NOT NULL DEFAULT 'PENDING', -- PENDING | REPLAYED | DISCARDED
    dead_at             TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    replayed_at         TIMESTAMPTZ,
    discarded_at        TIMESTAMPTZ,
    replayed_job_id     UUID         REFERENCES jobs(id),
    tags                JSONB
);

CREATE INDEX idx_dlq_namespace_status
    ON dlq_entries (namespace_id, status, dead_at DESC);

-- ─── API Keys ─────────────────────────────────────────────────────────────────

CREATE TABLE api_keys (
    id                  UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    namespace_id        VARCHAR(100) NOT NULL REFERENCES namespaces(id),
    name                VARCHAR(255) NOT NULL,                        -- Human label
    key_hash            VARCHAR(64)  NOT NULL UNIQUE,                 -- SHA-256 of the actual key
    key_prefix          VARCHAR(10)  NOT NULL,                        -- "forge_live_XXXX" prefix for identification
    scopes              TEXT[]       NOT NULL DEFAULT '{}',
    revoked             BOOLEAN      NOT NULL DEFAULT false,
    expires_at          TIMESTAMPTZ,
    last_used_at        TIMESTAMPTZ,
    created_at          TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    revoked_at          TIMESTAMPTZ
);

CREATE INDEX idx_api_keys_hash ON api_keys (key_hash) WHERE revoked = false;
CREATE INDEX idx_api_keys_namespace ON api_keys (namespace_id);

-- ─── Audit Log ────────────────────────────────────────────────────────────────

CREATE TABLE audit_log (
    id                  BIGSERIAL    PRIMARY KEY,
    entity_type         VARCHAR(50)  NOT NULL,  -- JOB | SCHEDULE | NAMESPACE | WORKER
    entity_id           VARCHAR(255) NOT NULL,
    action              VARCHAR(100) NOT NULL,  -- CREATED | CANCELLED | RETRIED | etc.
    actor               VARCHAR(255) NOT NULL,  -- API key prefix or system component
    namespace_id        VARCHAR(100),
    old_status          VARCHAR(20),
    new_status          VARCHAR(20),
    details             JSONB,
    request_id          VARCHAR(100),
    occurred_at         TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_audit_entity ON audit_log (entity_type, entity_id, occurred_at DESC);
CREATE INDEX idx_audit_namespace ON audit_log (namespace_id, occurred_at DESC);

COMMENT ON TABLE audit_log IS 'Append-only audit trail. Never UPDATE or DELETE from this table.';
