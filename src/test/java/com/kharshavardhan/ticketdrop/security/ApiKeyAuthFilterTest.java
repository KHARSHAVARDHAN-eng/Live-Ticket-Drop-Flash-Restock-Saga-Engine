package com.kharshavardhan.ticketdrop.security;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.kharshavardhan.ticketdrop.config.SecurityProperties;
import jakarta.servlet.FilterChain;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

class ApiKeyAuthFilterTest {

    private final ObjectMapper objectMapper = new ObjectMapper().registerModule(new JavaTimeModule());
    private final Clock fixedClock = Clock.fixed(Instant.parse("2026-12-28T08:00:00Z"), ZoneOffset.UTC);

    @Test
    void disabledByDefaultWhenApiKeysUnset() throws Exception {
        ApiKeyAuthFilter filter = new ApiKeyAuthFilter(
                new SecurityProperties("", "X-API-Key"),
                objectMapper,
                fixedClock
        );
        MockHttpServletRequest req = new MockHttpServletRequest("POST", "/v1/holds");
        MockHttpServletResponse res = new MockHttpServletResponse();
        FilterChain chain = mock(FilterChain.class);

        filter.doFilter(req, res, chain);

        verify(chain).doFilter(req, res);
        assertThat(res.getStatus()).isEqualTo(200);
    }

    @Test
    void enforcesConstantTimeKeyValidationAndExemptsHealthz() throws Exception {
        ApiKeyAuthFilter filter = new ApiKeyAuthFilter(
                new SecurityProperties("alpha-secret-123, beta-secret-456", "X-API-Key"),
                objectMapper,
                fixedClock
        );

        // /healthz always exempt
        MockHttpServletRequest healthReq = new MockHttpServletRequest("GET", "/healthz");
        MockHttpServletResponse healthRes = new MockHttpServletResponse();
        FilterChain healthChain = mock(FilterChain.class);
        filter.doFilter(healthReq, healthRes, healthChain);
        verify(healthChain).doFilter(healthReq, healthRes);

        // Missing key -> 401
        MockHttpServletRequest missingReq = new MockHttpServletRequest("POST", "/v1/holds");
        MockHttpServletResponse missingRes = new MockHttpServletResponse();
        FilterChain missingChain = mock(FilterChain.class);
        filter.doFilter(missingReq, missingRes, missingChain);
        verify(missingChain, never()).doFilter(missingReq, missingRes);
        assertThat(missingRes.getStatus()).isEqualTo(401);
        assertThat(missingRes.getContentAsString()).contains("UNAUTHORIZED");

        // Invalid key -> 401
        MockHttpServletRequest badReq = new MockHttpServletRequest("POST", "/v1/holds");
        badReq.addHeader("X-API-Key", "wrong-key");
        MockHttpServletResponse badRes = new MockHttpServletResponse();
        FilterChain badChain = mock(FilterChain.class);
        filter.doFilter(badReq, badRes, badChain);
        verify(badChain, never()).doFilter(badReq, badRes);
        assertThat(badRes.getStatus()).isEqualTo(401);

        // Valid X-API-Key -> allowed + sets fingerprint attribute
        MockHttpServletRequest validReq = new MockHttpServletRequest("POST", "/v1/holds");
        validReq.addHeader("X-API-Key", "alpha-secret-123");
        MockHttpServletResponse validRes = new MockHttpServletResponse();
        FilterChain validChain = mock(FilterChain.class);
        filter.doFilter(validReq, validRes, validChain);
        verify(validChain).doFilter(validReq, validRes);
        assertThat(validReq.getAttribute(ApiKeyAuthFilter.ATTR_API_KEY_FINGERPRINT))
                .isInstanceOf(String.class)
                .asString()
                .hasSize(16);

        // Valid Authorization: Bearer -> allowed
        MockHttpServletRequest bearerReq = new MockHttpServletRequest("GET", "/v1/sagas/123");
        bearerReq.addHeader(HttpHeaders.AUTHORIZATION, "Bearer beta-secret-456");
        MockHttpServletResponse bearerRes = new MockHttpServletResponse();
        FilterChain bearerChain = mock(FilterChain.class);
        filter.doFilter(bearerReq, bearerRes, bearerChain);
        verify(bearerChain).doFilter(bearerReq, bearerRes);
    }
}
