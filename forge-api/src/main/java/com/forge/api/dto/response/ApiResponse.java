package com.forge.api.dto.response;

import com.fasterxml.jackson.annotation.JsonInclude;
import lombok.Builder;
import lombok.Value;

import java.time.Instant;

/**
 * Standard API response envelope.
 *
 * <p>All Forge API responses are wrapped in this envelope for consistency.
 * Errors use the {@code error} field. Successes use the {@code data} field.</p>
 *
 * <pre>
 * Success:
 * {
 *   "success": true,
 *   "data": { ... }
 * }
 *
 * Error:
 * {
 *   "success": false,
 *   "error": {
 *     "code": "JOB_NOT_FOUND",
 *     "message": "Job abc123 not found"
 *   }
 * }
 * </pre>
 */
@Value
@Builder
@JsonInclude(JsonInclude.Include.NON_NULL)
public class ApiResponse<T> {

    boolean success;
    T data;
    ErrorDetail error;

    public static <T> ApiResponse<T> success(T data) {
        return ApiResponse.<T>builder()
                .success(true)
                .data(data)
                .build();
    }

    public static <T> ApiResponse<T> error(String code, String message) {
        return ApiResponse.<T>builder()
                .success(false)
                .error(new ErrorDetail(code, message))
                .build();
    }

    @Value
    public static class ErrorDetail {
        String code;
        String message;
    }
}
