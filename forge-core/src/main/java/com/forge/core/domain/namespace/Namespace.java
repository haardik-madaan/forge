package com.forge.core.domain.namespace;

import com.forge.core.domain.job.RetryPolicy;
import lombok.Builder;
import lombok.Getter;
import lombok.ToString;

import java.time.Instant;
import java.util.Set;

/**
 * Aggregate root representing a team or service's isolation boundary within Forge.
 *
 * <p>Every job, worker, and schedule belongs to a namespace. The namespace defines
 * quota limits, the default retry policy, and which API keys have access.</p>
 *
 * <p>Examples: {@code ai-team}, {@code payments}, {@code notifications}.</p>
 */
@Getter
@ToString
@Builder(toBuilder = true)
public class Namespace {

    /** Primary key — human-readable slug (e.g. "ai-team"). Immutable after creation. */
    private final String id;

    private final String displayName;
    private final String ownerTeam;
    private final String contactEmail;

    private NamespaceStatus status;

    private final Quota quota;

    /**
     * Default retry policy applied to all jobs in this namespace unless overridden
     * at the job submission level.
     */
    private final RetryPolicy defaultRetryPolicy;

    /**
     * Job types that this namespace is permitted to submit.
     * Empty set = all types allowed.
     */
    private final Set<String> allowedJobTypes;

    /**
     * Whether this namespace is authorised to submit CRITICAL priority jobs.
     * Requires explicit grant from the platform team.
     */
    private final boolean criticalPriorityEnabled;

    private final Instant createdAt;
    private Instant updatedAt;

    // ─── State Transitions ────────────────────────────────────────────────────

    public void suspend() {
        this.status = NamespaceStatus.SUSPENDED;
        this.updatedAt = Instant.now();
    }

    public void activate() {
        this.status = NamespaceStatus.ACTIVE;
        this.updatedAt = Instant.now();
    }

    public void archive() {
        this.status = NamespaceStatus.ARCHIVED;
        this.updatedAt = Instant.now();
    }

    // ─── Business Rules ───────────────────────────────────────────────────────

    public boolean isActive() {
        return status == NamespaceStatus.ACTIVE;
    }

    public boolean canSubmitCritical() {
        return isActive() && criticalPriorityEnabled;
    }

    public boolean isJobTypeAllowed(String jobType) {
        return allowedJobTypes.isEmpty() || allowedJobTypes.contains(jobType);
    }

    // ─── Status Enum ─────────────────────────────────────────────────────────

    public enum NamespaceStatus {
        ACTIVE,
        SUSPENDED,
        ARCHIVED
    }
}
