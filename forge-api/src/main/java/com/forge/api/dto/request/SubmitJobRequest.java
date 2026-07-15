package com.forge.api.dto.request;

import com.fasterxml.jackson.databind.JsonNode;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import lombok.Data;

import java.time.Instant;
import java.util.Map;

/**
 * Request DTO for job submission.
 *
 * <p>The namespace is NOT in the request body — it is extracted from the API key
 * in the security filter and injected via {@code Principal.getName()}.</p>
 */
@Data
public class SubmitJobRequest {

    @NotBlank(message = "Job type must be specified")
    private String type;

    @NotNull(message = "Payload must be specified (use {} for empty payload)")
    private JsonNode payload;

    /** CRITICAL | HIGH | NORMAL | LOW — defaults to NORMAL if not specified. */
    private String priority;

    /** Maximum execution attempts, including the first. 0 = use namespace default. */
    private int maxAttempts;

    /** Optional: delay execution until this time. */
    private Instant scheduledAt;

    /** Optional: expire the job if not completed by this time. */
    private Instant expiresAt;

    /** Arbitrary tags for filtering and cost attribution. */
    private Map<String, String> tags;
}
