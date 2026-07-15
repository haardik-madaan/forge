package com.forge.api.security;

import lombok.Builder;
import lombok.Value;

import java.util.List;

/**
 * Validates an API key and returns the associated namespace and scopes.
 *
 * <p>Implementations look up the SHA-256 hash of the key in the {@code api_keys} table
 * and verify it is not revoked or expired.</p>
 */
public interface ApiKeyValidator {

    ValidationResult validate(String apiKey);

    @Value
    @Builder
    @lombok.experimental.Accessors(fluent = true)
    class ValidationResult {
        boolean valid;
        String namespace;
        String apiKeyId;
        List<String> scopes;
        String errorCode;
        String errorMessage;

        static ValidationResult ok(String namespace, String apiKeyId, List<String> scopes) {
            return ValidationResult.builder()
                    .valid(true)
                    .namespace(namespace)
                    .apiKeyId(apiKeyId)
                    .scopes(scopes)
                    .build();
        }

        static ValidationResult fail(String code, String message) {
            return ValidationResult.builder()
                    .valid(false)
                    .errorCode(code)
                    .errorMessage(message)
                    .scopes(List.of())
                    .build();
        }
    }
}
