package com.forge.api.security;

import lombok.Value;

import java.util.List;
import java.util.UUID;

/**
 * Represents the authenticated identity extracted from a validated API key.
 *
 * <p>Used as the {@code Principal} in the Spring Security context.
 * The namespace is accessible via {@code principal.getName()} in all controllers.</p>
 */
@Value
public class ForgePrincipal implements java.security.Principal {

    /** Namespace this API key belongs to (e.g. "ai-team"). */
    String namespace;

    /** ID of the API key record for auditing. */
    String apiKeyId;

    /** Scopes granted to this API key. */
    List<String> scopes;

    /**
     * {@code Principal.getName()} returns the namespace.
     * This allows controllers to call {@code principal.getName()} to get the namespace.
     */
    @Override
    public String getName() {
        return namespace;
    }

    public boolean hasScope(String scope) {
        return scopes.contains(scope);
    }
}
