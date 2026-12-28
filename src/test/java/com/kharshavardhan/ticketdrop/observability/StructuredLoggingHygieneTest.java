package com.kharshavardhan.ticketdrop.observability;

import static org.assertj.core.api.Assertions.assertThat;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.spi.LoggingEvent;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.Map;
import org.junit.jupiter.api.Test;

class StructuredLoggingHygieneTest {

    private final ObjectMapper objectMapper = new ObjectMapper();

    @Test
    void redactsApiKeysBearerTokensPaymentTokensPasswordsAndUrlCredentials() {
        String raw = "Authorization: Bearer eyJhbGciOiJIUzI1NiJ9.secret "
                + "X-API-Key=super-secret-api-key-99 "
                + "{\"paymentMethodToken\":\"pm_card_secret_4242\",\"password\":\"hunter2\"} "
                + "providerToken=sk_live_abc123456789 "
                + "url=jdbc:postgresql://ticketdrop:super_secret_pw@localhost:5435/ticketdrop";

        String redacted = SensitiveDataRedactor.redact(raw);

        assertThat(redacted).doesNotContain("eyJhbGciOiJIUzI1NiJ9.secret");
        assertThat(redacted).doesNotContain("super-secret-api-key-99");
        assertThat(redacted).doesNotContain("pm_card_secret_4242");
        assertThat(redacted).doesNotContain("hunter2");
        assertThat(redacted).doesNotContain("sk_live_abc123456789");
        assertThat(redacted).doesNotContain("super_secret_pw");
        assertThat(redacted).contains("Bearer [REDACTED]");
        assertThat(redacted).contains("jdbc:postgresql://ticketdrop:[REDACTED]@localhost:5435/ticketdrop");
    }

    @Test
    void masksTokensSafely() {
        assertThat(SensitiveDataRedactor.maskToken("pm_card_visa_4242")).isEqualTo("****4242");
        assertThat(SensitiveDataRedactor.maskToken("short")).isEqualTo("[REDACTED]");
        assertThat(SensitiveDataRedactor.maskToken(null)).isEqualTo("[REDACTED]");
    }

    @Test
    void formatsValidSingleLineJsonWithMdcAndRedactedExceptions() throws Exception {
        StructuredJsonLogLayout layout = new StructuredJsonLogLayout();
        layout.setServiceName("ticket-drop-saga-engine");
        layout.start();

        LoggerContext context = new LoggerContext();
        Logger logger = context.getLogger("com.kharshavardhan.ticketdrop.test");
        RuntimeException cause = new RuntimeException("Failed auth with Bearer top_secret_token_xyz");
        LoggingEvent event = new LoggingEvent(
                Logger.FQCN,
                logger,
                Level.ERROR,
                "Rejected request with api_key=my_secret_key_123 and token pm_secret_9999",
                cause,
                null
        );
        event.setMDCPropertyMap(Map.of("requestId", "req-abc-123", "tenantId", "tenant-1"));

        String line = layout.doLayout(event);
        assertThat(line.trim()).doesNotContain("\n");

        JsonNode json = objectMapper.readTree(line);
        assertThat(json.get("level").asText()).isEqualTo("ERROR");
        assertThat(json.get("service").asText()).isEqualTo("ticket-drop-saga-engine");
        assertThat(json.get("requestId").asText()).isEqualTo("req-abc-123");
        assertThat(json.get("tenantId").asText()).isEqualTo("tenant-1");
        assertThat(json.get("message").asText())
                .doesNotContain("my_secret_key_123")
                .doesNotContain("pm_secret_9999")
                .contains("[REDACTED]");
        assertThat(json.get("exceptionClass").asText()).isEqualTo("java.lang.RuntimeException");
        assertThat(json.get("exceptionMessage").asText())
                .doesNotContain("top_secret_token_xyz")
                .contains("Bearer [REDACTED]");
    }
}
