package com.kharshavardhan.ticketdrop.security;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.kharshavardhan.ticketdrop.api.ApiErrorCode;
import com.kharshavardhan.ticketdrop.api.ApiErrorResponse;
import com.kharshavardhan.ticketdrop.config.SecurityProperties;
import com.kharshavardhan.ticketdrop.observability.TicketDropMetrics;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.util.HexFormat;
import java.util.List;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.filter.OncePerRequestFilter;

public class ApiKeyAuthFilter extends OncePerRequestFilter {

    public static final String ATTR_API_KEY_FINGERPRINT = "ticketdrop.apiKeyFingerprint";

    private static final HexFormat HEX_FORMAT = HexFormat.of();
    private static final String BEARER_PREFIX = "Bearer ";

    private final SecurityProperties securityProperties;
    private final List<byte[]> validKeyDigests;
    private final ObjectMapper objectMapper;
    private final Clock clock;
    private final TicketDropMetrics metrics;

    public ApiKeyAuthFilter(
            SecurityProperties securityProperties,
            ObjectMapper objectMapper,
            Clock clock
    ) {
        this(securityProperties, objectMapper, clock, new TicketDropMetrics(new SimpleMeterRegistry()));
    }

    public ApiKeyAuthFilter(
            SecurityProperties securityProperties,
            ObjectMapper objectMapper,
            Clock clock,
            TicketDropMetrics metrics
    ) {
        this.securityProperties = securityProperties;
        this.validKeyDigests = securityProperties.parsedApiKeys().stream()
                .map(ApiKeyAuthFilter::sha256)
                .toList();
        this.objectMapper = objectMapper;
        this.clock = clock;
        this.metrics = metrics;
    }

    @Override
    protected void doFilterInternal(
            HttpServletRequest request,
            HttpServletResponse response,
            FilterChain filterChain
    ) throws ServletException, IOException {
        String candidateKey = extractApiKey(request);
        byte[] candidateDigest = null;
        if (candidateKey != null && !candidateKey.isBlank()) {
            candidateDigest = sha256(candidateKey);
            request.setAttribute(ATTR_API_KEY_FINGERPRINT, fingerprint(candidateDigest));
        }

        if (validKeyDigests.isEmpty() || isExemptPath(request.getRequestURI())) {
            filterChain.doFilter(request, response);
            return;
        }

        if (candidateDigest == null || !matchesAnyConstantTime(candidateDigest)) {
            metrics.recordAuthRejected();
            writeUnauthorized(request, response);
            return;
        }

        filterChain.doFilter(request, response);
    }

    boolean matchesAnyConstantTime(byte[] candidateDigest) {
        boolean matched = false;
        for (byte[] configuredDigest : validKeyDigests) {
            matched |= MessageDigest.isEqual(candidateDigest, configuredDigest);
        }
        return matched;
    }

    private String extractApiKey(HttpServletRequest request) {
        String headerVal = request.getHeader(securityProperties.apiKeyHeader());
        if (headerVal != null && !headerVal.isBlank()) {
            return headerVal.trim();
        }
        String authHeader = request.getHeader(HttpHeaders.AUTHORIZATION);
        if (authHeader != null && authHeader.regionMatches(true, 0, BEARER_PREFIX, 0, BEARER_PREFIX.length())) {
            String token = authHeader.substring(BEARER_PREFIX.length()).trim();
            if (!token.isEmpty()) {
                return token;
            }
        }
        return null;
    }

    private boolean isExemptPath(String uri) {
        if (uri == null) {
            return false;
        }
        return "/healthz".equals(uri) || "/actuator/health".equals(uri);
    }

    private void writeUnauthorized(HttpServletRequest request, HttpServletResponse response) throws IOException {
        ApiErrorResponse error = new ApiErrorResponse(
                clock.instant(),
                HttpStatus.UNAUTHORIZED.value(),
                HttpStatus.UNAUTHORIZED.getReasonPhrase(),
                ApiErrorCode.UNAUTHORIZED,
                "Missing or invalid API key",
                request.getRequestURI()
        );
        response.setStatus(HttpStatus.UNAUTHORIZED.value());
        response.setContentType(MediaType.APPLICATION_JSON_VALUE);
        response.setCharacterEncoding(StandardCharsets.UTF_8.name());
        objectMapper.writeValue(response.getWriter(), error);
    }

    public static byte[] sha256(String value) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            return digest.digest(value.getBytes(StandardCharsets.UTF_8));
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException("SHA-256 algorithm unavailable", ex);
        }
    }

    public static String fingerprint(byte[] sha256Digest) {
        return HEX_FORMAT.formatHex(sha256Digest).substring(0, 16);
    }
}
