package com.kharshavardhan.ticketdrop.security;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.kharshavardhan.ticketdrop.api.ApiErrorCode;
import com.kharshavardhan.ticketdrop.api.ApiErrorResponse;
import com.kharshavardhan.ticketdrop.config.RateLimitProperties;
import com.kharshavardhan.ticketdrop.observability.TicketDropMetrics;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.filter.OncePerRequestFilter;

public class RateLimitFilter extends OncePerRequestFilter {

    private final RateLimiterService rateLimiterService;
    private final RateLimitProperties rateLimitProperties;
    private final ObjectMapper objectMapper;
    private final Clock clock;
    private final TicketDropMetrics metrics;

    public RateLimitFilter(
            RateLimiterService rateLimiterService,
            RateLimitProperties rateLimitProperties,
            ObjectMapper objectMapper,
            Clock clock
    ) {
        this(
                rateLimiterService,
                rateLimitProperties,
                objectMapper,
                clock,
                new TicketDropMetrics(new SimpleMeterRegistry())
        );
    }

    public RateLimitFilter(
            RateLimiterService rateLimiterService,
            RateLimitProperties rateLimitProperties,
            ObjectMapper objectMapper,
            Clock clock,
            TicketDropMetrics metrics
    ) {
        this.rateLimiterService = rateLimiterService;
        this.rateLimitProperties = rateLimitProperties;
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
        if (!rateLimitProperties.enabled() || isExemptPath(request.getRequestURI())) {
            filterChain.doFilter(request, response);
            return;
        }

        String clientIp = resolveClientIp(request);
        RateLimitDecision ipDecision = rateLimiterService.checkIp(clientIp);
        if (!ipDecision.allowed()) {
            writeTooManyRequests(request, response, ipDecision);
            return;
        }

        RateLimitDecision effective = ipDecision;
        Object keyAttr = request.getAttribute(ApiKeyAuthFilter.ATTR_API_KEY_FINGERPRINT);
        if (keyAttr instanceof String fingerprint && !fingerprint.isBlank()) {
            RateLimitDecision keyDecision = rateLimiterService.checkApiKey(fingerprint);
            if (!keyDecision.allowed()) {
                writeTooManyRequests(request, response, keyDecision);
                return;
            }
            if (keyDecision.remaining() < effective.remaining()) {
                effective = keyDecision;
            }
        }

        applyRateLimitHeaders(response, effective);
        filterChain.doFilter(request, response);
    }

    private String resolveClientIp(HttpServletRequest request) {
        String forwarded = request.getHeader("X-Forwarded-For");
        if (forwarded != null && !forwarded.isBlank()) {
            String first = forwarded.split(",")[0].trim();
            if (!first.isEmpty()) {
                return first;
            }
        }
        String remoteAddr = request.getRemoteAddr();
        return (remoteAddr == null || remoteAddr.isBlank()) ? "unknown" : remoteAddr;
    }

    private boolean isExemptPath(String uri) {
        if (uri == null) {
            return false;
        }
        return "/healthz".equals(uri) || "/actuator/health".equals(uri);
    }

    private void applyRateLimitHeaders(HttpServletResponse response, RateLimitDecision decision) {
        response.setHeader("X-RateLimit-Limit", String.valueOf(decision.limit()));
        response.setHeader("X-RateLimit-Remaining", String.valueOf(decision.remaining()));
        response.setHeader("X-RateLimit-Reset", String.valueOf(decision.retryAfterSeconds()));
    }

    private void writeTooManyRequests(
            HttpServletRequest request,
            HttpServletResponse response,
            RateLimitDecision decision
    ) throws IOException {
        metrics.recordRateLimitRejected(decision.scope());
        applyRateLimitHeaders(response, decision);
        response.setHeader(HttpHeaders.RETRY_AFTER, String.valueOf(decision.retryAfterSeconds()));
        ApiErrorResponse error = new ApiErrorResponse(
                clock.instant(),
                HttpStatus.TOO_MANY_REQUESTS.value(),
                HttpStatus.TOO_MANY_REQUESTS.getReasonPhrase(),
                ApiErrorCode.RATE_LIMIT_EXCEEDED,
                "Rate limit exceeded for " + decision.scope() + "; retry after "
                        + decision.retryAfterSeconds() + " second(s)",
                request.getRequestURI()
        );
        response.setStatus(HttpStatus.TOO_MANY_REQUESTS.value());
        response.setContentType(MediaType.APPLICATION_JSON_VALUE);
        response.setCharacterEncoding(StandardCharsets.UTF_8.name());
        objectMapper.writeValue(response.getWriter(), error);
    }
}
