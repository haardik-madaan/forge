package com.forge.core.port.cache;

import java.time.Duration;
import java.util.Optional;
import java.util.UUID;

/**
 * Output port for the distributed lease store.
 *
 * <p>The lease store prevents two workers from concurrently executing the same job.
 * The primary implementation uses Redis SET NX (atomic set-if-not-exists).
 * A fallback implementation uses PostgreSQL advisory locks.</p>
 */
public interface LeaseStore {

    /**
     * Attempts to acquire an exclusive lease for the given job.
     *
     * @param jobId    the job to lock
     * @param workerId the worker requesting the lock
     * @param ttl      TTL after which the lease auto-expires (worker heartbeat must refresh it)
     * @return {@code true} if this worker acquired the lease; {@code false} if another holds it
     */
    boolean acquireLease(UUID jobId, String workerId, Duration ttl);

    /**
     * Releases the lease for the given job.
     * Only the owning worker can release its own lease (verified atomically via Lua script).
     *
     * @return {@code true} if the lease was successfully released; {@code false} if it was
     *         already expired or held by a different worker
     */
    boolean releaseLease(UUID jobId, String workerId);

    /**
     * Extends the TTL of an existing lease.
     * Called periodically by long-running jobs to prevent premature expiry.
     *
     * @return {@code true} if extended; {@code false} if the lease no longer exists
     */
    boolean extendLease(UUID jobId, String workerId, Duration extension);

    /**
     * Returns the worker ID currently holding the lease, if any.
     */
    Optional<String> getLeaseholder(UUID jobId);

    /**
     * Forcibly deletes a lease. Used by Heartbeat Monitor during job reclamation.
     */
    void forceReleaseLease(UUID jobId);
}
