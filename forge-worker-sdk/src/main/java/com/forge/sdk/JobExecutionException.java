package com.forge.sdk;

/**
 * Exception thrown by a {@link JobHandler} to signal a job execution failure.
 *
 * <p>Use {@code retryable = true} for transient failures (network timeouts, temporary
 * downstream unavailability) where retrying after a delay may succeed.</p>
 *
 * <p>Use {@code retryable = false} for permanent failures (invalid payload, business
 * validation error) where retrying will always fail. Forge moves the job to DLQ immediately.</p>
 *
 * <p>If the handler throws any exception that is NOT a {@code JobExecutionException},
 * Forge treats it as {@code retryable = true} by default.</p>
 */
public class JobExecutionException extends RuntimeException {

    private final boolean retryable;

    public JobExecutionException(String message, boolean retryable) {
        super(message);
        this.retryable = retryable;
    }

    public JobExecutionException(String message, Throwable cause, boolean retryable) {
        super(message, cause);
        this.retryable = retryable;
    }

    public boolean isRetryable() {
        return retryable;
    }

    /** Factory method for transient errors. */
    public static JobExecutionException transient_(String message) {
        return new JobExecutionException(message, true);
    }

    public static JobExecutionException transient_(String message, Throwable cause) {
        return new JobExecutionException(message, cause, true);
    }

    /** Factory method for permanent errors that should go directly to DLQ. */
    public static JobExecutionException permanent(String message) {
        return new JobExecutionException(message, false);
    }

    public static JobExecutionException permanent(String message, Throwable cause) {
        return new JobExecutionException(message, cause, false);
    }
}
