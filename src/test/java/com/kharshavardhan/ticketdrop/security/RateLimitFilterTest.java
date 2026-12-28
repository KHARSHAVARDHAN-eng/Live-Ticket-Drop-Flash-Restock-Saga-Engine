package com.kharshavardhan.ticketdrop.security;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.kharshavardhan.ticketdrop.config.RateLimitProperties;
import jakarta.servlet.FilterChain;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

class RateLimitFilterTest {

    private final ObjectMapper objectMapper = new ObjectMapper().registerModule(new JavaTimeModule());
    private final Clock fixedClock = Clock.fixed(Instant.parse("2026-12-28T08:00:00Z"), ZoneOffset.UTC);

    private RateLimiterService rateLimiterService;
    private RateLimitFilter filter;

    @BeforeEach
    void setUp() {
        rateLimiterService = mock(RateLimiterService.class);
        filter = new RateLimitFilter(
                rateLimiterService,
                new RateLimitProperties(true, 60, 10, 5),
                objectMapper,
                fixedClock
        );
    }

    @Test
    void exemptsHealthzFromRateLimiting() throws Exception {
        MockHttpServletRequest req = new MockHttpServletRequest("GET", "/healthz");
        MockHttpServletResponse res = new MockHttpServletResponse();
        FilterChain chain = mock(FilterChain.class);

        filter.doFilter(req, res, chain);

        verify(chain).doFilter(req, res);
        verifyNoInteractions(rateLimiterService);
    }

    @Test
    void returns429WithRetryAfterWhenIpLimitExceeded() throws Exception {
        when(rateLimiterService.checkIp("203.0.113.10"))
                .thenReturn(new RateLimitDecision(false, "ip", 10, 0, 42L));

        MockHttpServletRequest req = new MockHttpServletRequest("POST", "/v1/holds");
        req.addHeader("X-Forwarded-For", "203.0.113.10, 10.0.0.1");
        MockHttpServletResponse res = new MockHttpServletResponse();
        FilterChain chain = mock(FilterChain.class);

        filter.doFilter(req, res, chain);

        verify(chain, never()).doFilter(req, res);
        assertThat(res.getStatus()).isEqualTo(429);
        assertThat(res.getHeader(HttpHeaders.RETRY_AFTER)).isEqualTo("42");
        assertThat(res.getHeader("X-RateLimit-Remaining")).isEqualTo("0");
        assertThat(res.getContentAsString()).contains("RATE_LIMIT_EXCEEDED");
    }

    @Test
    void returns429WithRetryAfterWhenApiKeyLimitExceeded() throws Exception {
        when(rateLimiterService.checkIp("127.0.0.1"))
                .thenReturn(new RateLimitDecision(true, "ip", 10, 8, 55L));
        when(rateLimiterService.checkApiKey("abcdef1234567890"))
                .thenReturn(new RateLimitDecision(false, "api_key", 5, 0, 19L));

        MockHttpServletRequest req = new MockHttpServletRequest("POST", "/v1/holds");
        req.setRemoteAddr("127.0.0.1");
        req.setAttribute(ApiKeyAuthFilter.ATTR_API_KEY_FINGERPRINT, "abcdef1234567890");
        MockHttpServletResponse res = new MockHttpServletResponse();
        FilterChain chain = mock(FilterChain.class);

        filter.doFilter(req, res, chain);

        verify(chain, never()).doFilter(req, res);
        assertThat(res.getStatus()).isEqualTo(429);
        assertThat(res.getHeader(HttpHeaders.RETRY_AFTER)).isEqualTo("19");
        assertThat(res.getContentAsString()).contains("api_key");
    }
}
