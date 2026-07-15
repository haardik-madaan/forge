package com.forge.sdk;

/**
 * The primary interface that engineering teams implement to define a Forge job handler.
 *
 * <p>This is the <strong>only</strong> interface teams need to implement.
 * Forge SDK handles all infrastructure concerns: Kafka consumption, lease acquisition,
 * heartbeats, retries, status reporting, and metrics.</p>
 *
 * <h2>Implementation Contract</h2>
 * <ul>
 *   <li>Return normally → Forge marks the job as COMPLETED.</li>
 *   <li>Throw {@link JobExecutionException} with {@code retryable=true} → Forge schedules a retry.</li>
 *   <li>Throw {@link JobExecutionException} with {@code retryable=false} → Forge marks the job DEAD immediately.</li>
 *   <li>Throw any other exception → treated as retryable by default.</li>
 * </ul>
 *
 * <h2>Example Implementation</h2>
 * <pre>{@code
 * @Component
 * public class EmailSendHandler implements JobHandler<EmailPayload> {
 *
 *     @Override
 *     public String jobType() {
 *         return "EMAIL_SEND";
 *     }
 *
 *     @Override
 *     public Class<EmailPayload> payloadType() {
 *         return EmailPayload.class;
 *     }
 *
 *     @Override
 *     public void execute(JobContext<EmailPayload> ctx) {
 *         EmailPayload payload = ctx.getPayload();
 *         ctx.reportProgress(10, "Connecting to email service");
 *         emailService.send(payload.getEmail(), payload.getTemplate());
 *         ctx.reportProgress(100, "Email sent successfully");
 *     }
 * }
 * }</pre>
 *
 * @param <P> the payload type. Must be Jackson-deserializable.
 */
public interface JobHandler<P> {

    /**
     * Returns the logical job type this handler processes.
     * Must match the {@code type} field in job submissions.
     */
    String jobType();

    /**
     * Returns the payload class for deserialization.
     * The SDK uses Jackson to deserialize the raw JSONB payload into this type.
     */
    Class<P> payloadType();

    /**
     * Executes the business logic for one job attempt.
     *
     * <p>This method is called once per attempt. It is the team's responsibility
     * to make this method idempotent (safe to call multiple times for the same input)
     * since Forge provides at-least-once execution semantics.</p>
     *
     * @param ctx the job execution context
     * @throws JobExecutionException if the job fails (retryable or not)
     */
    void execute(JobContext<P> ctx) throws JobExecutionException;

    /**
     * Optional: returns the maximum execution time before Forge considers this attempt timed out.
     * Default: 10 minutes. Override for long-running tasks.
     */
    default java.time.Duration executionTimeout() {
        return java.time.Duration.ofMinutes(10);
    }
}
