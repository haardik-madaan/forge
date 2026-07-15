package com.forge.core.domain.worker;

/**
 * Lifecycle states for a registered Worker.
 */
public enum WorkerStatus {

    /** Worker is alive and sending heartbeats. Ready to process jobs. */
    ONLINE,

    /** Worker is alive but experiencing issues (missed some heartbeats). */
    DEGRADED,

    /** Heartbeat timeout exceeded. Worker presumed dead; jobs reclaimed. */
    OFFLINE,

    /** Worker gracefully deregistered via SDK shutdown hook. */
    DEREGISTERED,

    /** Worker is draining — in-flight jobs completing, no new jobs accepted. */
    DRAINING
}
