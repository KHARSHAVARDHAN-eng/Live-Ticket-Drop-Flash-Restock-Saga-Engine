package com.kharshavardhan.ticketdrop.security;

import static org.assertj.core.api.Assertions.assertThat;

import com.kharshavardhan.ticketdrop.api.ApiErrorCode;
import com.kharshavardhan.ticketdrop.api.ApiErrorResponse;
import com.kharshavardhan.ticketdrop.health.HealthResponse;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.TestPropertySource;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@TestPropertySource(properties = {
    "ticketdrop.security.api-keys=it-key-alpha,it-key-beta",
    "ticketdrop.rate-limit.enabled=true",
    "ticketdrop.rate-limit.window-seconds=60",
    "ticketdrop.rate-limit.max-requests-per-ip=4",
    "ticketdrop.rate-limit.max-requests-per-key=3"
})
class SecurityAndRateLimitIT {

    private static final UUID TENANT_ID = UUID.fromString("11111111-1111-4111-8111-111111111101");

    @Autowired
    private TestRestTemplate restTemplate;

    @Autowired
    private StringRedisTemplate redisTemplate;

    @AfterEach
    void cleanRateLimitKeys() {
        Set<String> keys = redisTemplate.keys("ticketdrop:rl:*");
        if (keys != null && !keys.isEmpty()) {
            redisTemplate.delete(keys);
        }
    }

    @Test
    void enforcesApiKeyAuthExemptsHealthzAndEnforcesPerKeyAndPerIpRateLimits() {
        // 1. /healthz is always exempt from both API-key auth and rate limits
        for (int i = 0; i < 6; i++) {
            ResponseEntity<HealthResponse> health = restTemplate.getForEntity("/healthz", HealthResponse.class);
            assertThat(health.getStatusCode()).isEqualTo(HttpStatus.OK);
        }

        String targetUrl = "/v1/sagas/" + UUID.randomUUID();

        // 2. Missing API key -> 401 UNAUTHORIZED
        ResponseEntity<ApiErrorResponse> missingKey = callWithHeaders(targetUrl, null, "198.51.100.10");
        assertThat(missingKey.getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);
        assertThat(missingKey.getBody().code()).isEqualTo(ApiErrorCode.UNAUTHORIZED);

        // 3. Invalid API key -> 401 UNAUTHORIZED
        ResponseEntity<ApiErrorResponse> badKey = callWithHeaders(targetUrl, "wrong-secret", "198.51.100.10");
        assertThat(badKey.getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);
        assertThat(badKey.getBody().code()).isEqualTo(ApiErrorCode.UNAUTHORIZED);

        // 4. Per-key rate limit (3 requests/window for it-key-alpha)
        for (int i = 0; i < 3; i++) {
            ResponseEntity<ApiErrorResponse> allowed = callWithHeaders(targetUrl, "it-key-alpha", "198.51.100.20");
            assertThat(allowed.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
            assertThat(allowed.getHeaders().getFirst("X-RateLimit-Limit")).isNotNull();
        }
        // 4th request with it-key-alpha (even from a new IP!) hits per-key limit -> 429 with Retry-After
        ResponseEntity<ApiErrorResponse> keyLimited = callWithHeaders(targetUrl, "it-key-alpha", "198.51.100.21");
        assertThat(keyLimited.getStatusCode()).isEqualTo(HttpStatus.TOO_MANY_REQUESTS);
        assertThat(keyLimited.getBody().code()).isEqualTo(ApiErrorCode.RATE_LIMIT_EXCEEDED);
        assertThat(keyLimited.getHeaders().getFirst(HttpHeaders.RETRY_AFTER)).isNotBlank();
        long retryAfter = Long.parseLong(keyLimited.getHeaders().getFirst(HttpHeaders.RETRY_AFTER));
        assertThat(retryAfter).isGreaterThanOrEqualTo(1L);

        // 5. Per-IP rate limit (4 requests/window for 198.51.100.30 across valid keys)
        Set<String> rlKeys = redisTemplate.keys("ticketdrop:rl:*");
        if (rlKeys != null && !rlKeys.isEmpty()) {
            redisTemplate.delete(rlKeys);
        }
        String sharedIp = "198.51.100.30";
        assertThat(callWithHeaders(targetUrl, "it-key-alpha", sharedIp).getStatusCode())
                .isEqualTo(HttpStatus.NOT_FOUND);
        assertThat(callWithHeaders(targetUrl, "it-key-alpha", sharedIp).getStatusCode())
                .isEqualTo(HttpStatus.NOT_FOUND);
        assertThat(callWithHeaders(targetUrl, "it-key-beta", sharedIp).getStatusCode())
                .isEqualTo(HttpStatus.NOT_FOUND);
        assertThat(callWithHeaders(targetUrl, "it-key-beta", sharedIp).getStatusCode())
                .isEqualTo(HttpStatus.NOT_FOUND);

        // 5th request from sharedIp (with beta which only used 2/3 of its key quota!) MUST hit IP limit (4)!
        ResponseEntity<ApiErrorResponse> ipLimited = callWithHeaders(targetUrl, "it-key-beta", sharedIp);
        assertThat(ipLimited.getStatusCode()).isEqualTo(HttpStatus.TOO_MANY_REQUESTS);
        assertThat(ipLimited.getBody().code()).isEqualTo(ApiErrorCode.RATE_LIMIT_EXCEEDED);
        assertThat(ipLimited.getBody().message()).contains("ip");
        assertThat(ipLimited.getHeaders().getFirst(HttpHeaders.RETRY_AFTER)).isNotBlank();
    }

    private ResponseEntity<ApiErrorResponse> callWithHeaders(String url, String apiKey, String forwardedIp) {
        HttpHeaders headers = new HttpHeaders();
        headers.set("X-Tenant-Id", TENANT_ID.toString());
        headers.set("X-Forwarded-For", forwardedIp);
        if (apiKey != null) {
            headers.set("X-API-Key", apiKey);
        }
        return restTemplate.exchange(url, HttpMethod.GET, new HttpEntity<>(headers), ApiErrorResponse.class);
    }
}
