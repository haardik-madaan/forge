package com.forge.core.domain.job;

/**
 * Four-tier priority system for Forge jobs.
 *
 * <p>Each priority maps to a dedicated Kafka topic, preventing low-priority
 * work from starving high-priority work. Topic names follow the convention
 * {@code forge.jobs.{priority-name}}.</p>
 *
 * <p>Priority order (highest first): CRITICAL > HIGH > NORMAL > LOW</p>
 */
public enum Priority {

    /**
     * Highest priority. Dedicated, never-starved consumer threads.
     * Requires explicit namespace authorization to submit.
     * Typical use: payment processing, security alerts, SLA-bound events.
     * Target latency: < 1 second (dispatch to execution start).
     */
    CRITICAL("forge.jobs.critical", "forge.jobs.dlq.critical", 0),

    /**
     * Elevated priority. Minimal wait time.
     * Typical use: invoice generation, user notifications, webhook delivery.
     * Target latency: < 5 seconds.
     */
    HIGH("forge.jobs.high", "forge.jobs.dlq.high", 1),

    /**
     * Standard priority. Best-effort within SLA.
     * Default for all submissions that do not specify a priority.
     * Typical use: report generation, email, data sync.
     * Target latency: < 30 seconds.
     */
    NORMAL("forge.jobs.normal", "forge.jobs.dlq.normal", 2),

    /**
     * Background work. May wait during peak load.
     * Typical use: batch analytics, archival, AI training data prep.
     * Target latency: < 5 minutes.
     */
    LOW("forge.jobs.low", "forge.jobs.dlq.low", 3);

    private final String topicName;
    private final String dlqTopicName;
    private final int order;  // Lower = higher priority

    Priority(String topicName, String dlqTopicName, int order) {
        this.topicName = topicName;
        this.dlqTopicName = dlqTopicName;
        this.order = order;
    }

    public String getTopicName() {
        return topicName;
    }

    public String getDlqTopicName() {
        return dlqTopicName;
    }

    public int getOrder() {
        return order;
    }

    /**
     * Returns the next higher priority tier. CRITICAL has no escalation target.
     */
    public Priority escalate() {
        return switch (this) {
            case LOW -> NORMAL;
            case NORMAL -> HIGH;
            case HIGH, CRITICAL -> CRITICAL;
        };
    }

    public boolean isHigherThan(Priority other) {
        return this.order < other.order;
    }
}
