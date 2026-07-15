package com.forge.api.controller.v1;

import com.fasterxml.jackson.databind.JsonNode;
import com.forge.api.dto.request.SubmitJobRequest;
import com.forge.api.dto.response.ApiResponse;
import com.forge.api.dto.response.JobResponse;
import com.forge.application.job.CancelJobUseCase;
import com.forge.application.job.QueryJobUseCase;
import com.forge.application.job.SubmitJobUseCase;
import com.forge.core.domain.job.Job;
import com.forge.core.domain.job.JobStatus;
import com.forge.core.domain.job.Priority;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.security.Principal;
import java.util.List;
import java.util.Set;
import java.util.UUID;

/**
 * REST controller for all job operations.
 *
 * <p>All endpoints are under {@code /v1/jobs}. Authentication is via API key
 * in the {@code X-Forge-API-Key} header, validated by {@link com.forge.api.security.ApiKeyAuthFilter}.</p>
 */
@RestController
@RequestMapping("/v1/jobs")
@RequiredArgsConstructor
public class JobController {

    private final SubmitJobUseCase submitJobUseCase;
    private final QueryJobUseCase queryJobUseCase;
    private final CancelJobUseCase cancelJobUseCase;

    /**
     * Submit a new job.
     *
     * <p>Returns HTTP 202 for new submissions, HTTP 200 for idempotent duplicates.</p>
     */
    @PostMapping
    public ResponseEntity<ApiResponse<JobResponse>> submitJob(
            @Valid @RequestBody SubmitJobRequest request,
            @RequestHeader(value = "X-Idempotency-Key", required = false) String idempotencyKey,
            @RequestHeader(value = "X-Correlation-ID", required = false) String correlationId,
            Principal principal) {

        SubmitJobUseCase.Response response = submitJobUseCase.execute(
                SubmitJobUseCase.Command.builder()
                        .namespace(principal.getName())           // Extracted from API key
                        .type(request.getType())
                        .payload(request.getPayload())
                        .priority(request.getPriority() != null
                                ? Priority.valueOf(request.getPriority().toUpperCase())
                                : Priority.NORMAL)
                        .maxAttempts(request.getMaxAttempts())
                        .idempotencyKey(idempotencyKey)
                        .correlationId(correlationId)
                        .scheduledAt(request.getScheduledAt())
                        .expiresAt(request.getExpiresAt())
                        .tags(request.getTags())
                        .build()
        );

        JobResponse jobResponse = JobResponse.fromSubmitResponse(response);
        int statusCode = response.isIdempotent() ? 200 : 202;
        return ResponseEntity.status(statusCode).body(ApiResponse.success(jobResponse));
    }

    /**
     * Get full details of a single job.
     */
    @GetMapping("/{jobId}")
    public ResponseEntity<ApiResponse<JobResponse>> getJob(
            @PathVariable UUID jobId,
            Principal principal) {

        Job job = queryJobUseCase.getById(jobId);
        return ResponseEntity.ok(ApiResponse.success(JobResponse.fromJob(job)));
    }

    /**
     * List jobs in the authenticated namespace, with optional status filter.
     */
    @GetMapping
    public ResponseEntity<ApiResponse<List<JobResponse>>> listJobs(
            @RequestParam(defaultValue = "20") int size,
            @RequestParam(required = false) List<String> status,
            Principal principal) {

        Set<JobStatus> statusFilter = status != null && !status.isEmpty()
                ? status.stream().map(JobStatus::valueOf).collect(java.util.stream.Collectors.toSet())
                : Set.of(JobStatus.values());

        List<Job> jobs = queryJobUseCase.listByNamespaceAndStatus(
                principal.getName(), statusFilter, size);

        List<JobResponse> responseList = jobs.stream().map(JobResponse::fromJob).toList();
        return ResponseEntity.ok(ApiResponse.success(responseList));
    }

    /**
     * Cancel a job.
     */
    @PostMapping("/{jobId}/cancel")
    @ResponseStatus(HttpStatus.ACCEPTED)
    public ApiResponse<Void> cancelJob(
            @PathVariable UUID jobId,
            @RequestBody(required = false) CancelRequest cancelRequest,
            Principal principal) {

        String reason = cancelRequest != null ? cancelRequest.reason() : null;
        cancelJobUseCase.execute(jobId, reason, principal.getName());
        return ApiResponse.success(null);
    }

    // ─── Inner Request Types ──────────────────────────────────────────────────

    record CancelRequest(String reason) {}
}
