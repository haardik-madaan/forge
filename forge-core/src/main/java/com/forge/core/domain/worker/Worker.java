package com.forge.core.domain.worker;

import lombok.Builder;
import lombok.Getter;
import lombok.ToString;

import java.time.Instant;
import java.util.Set;

/**
 * Represents a deployed worker application registered with the Forge control plane.
 *
 * <p>Workers are NOT Forge internal components. They are applications built by consuming
 * teams using the Forge SDK. This entity is Forge's view of a running worker instance.</p>
 */
@Getter
@ToString
@Builder(toBuilder = true)
public class Worker {

    /** Unique worker ID. Format: "{workerPool}-{podName}". */
    private final String id;

    /** Namespace the worker is authorised to process jobs for. */
    private final String namespace;

    /** Consumer group name. All replicas of the same deployment share this pool name. */
    private final String workerPool;

    /** Pod hostname or IP. */
    private final String host;
    private final int port;

    private WorkerStatus status;

    /** Job types this worker is capable of handling. */
    private final Set<String> handledJobTypes;

    private final String sdkVersion;

    /** Number of jobs currently being executed by this worker. */
    private int activeJobCount;

    private final Instant registeredAt;
    private Instant lastHeartbeatAt;
    private Instant deregisteredAt;

    // ─── Lifecycle ────────────────────────────────────────────────────────────

    public void recordHeartbeat(int activeJobs) {
        this.lastHeartbeatAt = Instant.now();
        this.activeJobCount = activeJobs;
        if (this.status == WorkerStatus.OFFLINE || this.status == WorkerStatus.DEGRADED) {
            this.status = WorkerStatus.ONLINE;
        }
    }

    public void markOffline() {
        this.status = WorkerStatus.OFFLINE;
        this.activeJobCount = 0;
    }

    public void markDegraded() {
        this.status = WorkerStatus.DEGRADED;
    }

    public void deregister() {
        this.status = WorkerStatus.DEREGISTERED;
        this.deregisteredAt = Instant.now();
        this.activeJobCount = 0;
    }

    // ─── Business Rules ───────────────────────────────────────────────────────

    public boolean isOnline() {
        return status == WorkerStatus.ONLINE || status == WorkerStatus.DEGRADED;
    }

    public boolean canHandle(String jobType) {
        return handledJobTypes.isEmpty() || handledJobTypes.contains(jobType);
    }
}
