package com.forge.api.security;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.MediaType;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.util.List;

/**
 * API Key authentication filter.
 *
 * <p>
 * Extracts the {@code X-Forge-API-Key} header, validates it against the
 * {@link ApiKeyValidator}, and populates the Spring Security context.
 * </p>
 *
 * <p>
 * If validation succeeds, the authenticated principal's name is set to the
 * namespace associated with the API key. All controllers access the namespace
 * via {@code Principal.getName()}.
 * </p>
 *
 * <p>
 * Paths exempted from authentication: {@code /actuator/health},
 * {@code /actuator/info}.
 * </p>
 */
@Slf4j
@RequiredArgsConstructor
public class ApiKeyAuthFilter extends OncePerRequestFilter {

    public static final String API_KEY_HEADER = "X-Forge-API-Key";

    private final ApiKeyValidator apiKeyValidator;

    @Override
    protected void doFilterInternal(HttpServletRequest request,
            HttpServletResponse response,
            FilterChain filterChain) throws ServletException, IOException {

        String apiKey = request.getHeader(API_KEY_HEADER);

        if (apiKey == null || apiKey.isBlank()) {
            rejectUnauthorized(response, "MISSING_API_KEY", "X-Forge-API-Key header is required");
            return;
        }

        ApiKeyValidator.ValidationResult result = apiKeyValidator.validate(apiKey);

        if (!result.valid()) {
            rejectUnauthorized(response, result.errorCode(), result.errorMessage());
            return;
        }

        // Build Authentication with namespace as principal and scopes as authorities
        List<SimpleGrantedAuthority> authorities = result.scopes().stream()
                .map(scope -> new SimpleGrantedAuthority("SCOPE_" + scope))
                .toList();

        UsernamePasswordAuthenticationToken auth = new UsernamePasswordAuthenticationToken(
                new ForgePrincipal(result.namespace(), result.apiKeyId(), result.scopes()),
                null,
                authorities);

        SecurityContextHolder.getContext().setAuthentication(auth);

        // Inject namespace into MDC for structured logging
        org.slf4j.MDC.put("namespace", result.namespace());
        org.slf4j.MDC.put("apiKeyId", result.apiKeyId());

        try {
            filterChain.doFilter(request, response);
        } finally {
            org.slf4j.MDC.remove("namespace");
            org.slf4j.MDC.remove("apiKeyId");
        }
    }

    @Override
    protected boolean shouldNotFilter(HttpServletRequest request) {
        String path = request.getRequestURI();
        return path.startsWith("/actuator/health") || path.startsWith("/actuator/info");
    }

    private void rejectUnauthorized(HttpServletResponse response,
            String code, String message) throws IOException {
        response.setStatus(HttpServletResponse.SC_UNAUTHORIZED);
        response.setContentType(MediaType.APPLICATION_JSON_VALUE);
        response.getWriter().write("""
                {"success":false,"error":{"code":"%s","message":"%s"}}
                """.formatted(code, message));
    }
}
