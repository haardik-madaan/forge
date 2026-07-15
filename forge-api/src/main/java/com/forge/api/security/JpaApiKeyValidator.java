package com.forge.api.security;

import com.forge.infrastructure.persistence.entity.ApiKeyEntity;
import com.forge.infrastructure.persistence.jpa.ApiKeyJpaRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.cache.annotation.Cacheable;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;

/**
 * JPA-backed API key validator.
 *
 * <p>Hashes the provided key with SHA-256 and looks up the hash in the {@code api_keys} table.
 * Results are cached in Redis for 60 seconds to reduce DB lookups on hot API paths.</p>
 *
 * <p>Keys are never stored in plaintext — only the SHA-256 hash is persisted.
 * The full key is shown to the user only once at creation time.</p>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class JpaApiKeyValidator implements ApiKeyValidator {

    private final ApiKeyJpaRepository apiKeyRepository;

    @Override
    @Cacheable(value = "api-keys", key = "#apiKey.length() >= 20 ? #apiKey.substring(0, 20) : #apiKey", unless = "!#result.valid()")
    public ValidationResult validate(String apiKey) {
        String keyHash = sha256Hex(apiKey);

        Optional<ApiKeyEntity> found = apiKeyRepository.findByKeyHashAndRevokedFalse(keyHash);

        if (found.isEmpty()) {
            log.warn("API key lookup failed (not found or revoked): prefix={}",
                    apiKey.length() > 15 ? apiKey.substring(0, 15) : "short-key");
            return ValidationResult.fail("INVALID_API_KEY", "Invalid or revoked API key");
        }

        ApiKeyEntity key = found.get();

        if (key.getExpiresAt() != null && key.getExpiresAt().isBefore(Instant.now())) {
            return ValidationResult.fail("EXPIRED_API_KEY", "API key has expired");
        }

        // Update last_used_at asynchronously (best-effort, non-blocking)
        apiKeyRepository.updateLastUsedAt(key.getId(), Instant.now());

        return ValidationResult.ok(
                key.getNamespaceId(),
                key.getId().toString(),
                Arrays.asList(key.getScopes())
        );
    }

    private String sha256Hex(String input) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest(input.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(hash);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 not available", e);
        }
    }
}
