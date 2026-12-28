package com.kharshavardhan.ticketdrop.observability;

import java.util.regex.Pattern;

public final class SensitiveDataRedactor {

    private static final String REDACTED = "[REDACTED]";

    private static final Pattern BEARER_PATTERN = Pattern.compile(
            "(?i)(Bearer\\s+)[A-Za-z0-9._~+/-]+=*"
    );
    private static final Pattern JSON_SECRET_PATTERN = Pattern.compile(
            "(?i)(\"(?:api[_-]?key|x-api-key|authorization|password|passwd|secret|client_secret|"
                    + "paymentMethodToken|payment_method_token|access_token|refresh_token)\"\\s*:\\s*\")([^\"]*)(\")"
    );
    private static final Pattern KV_SECRET_PATTERN = Pattern.compile(
            "(?i)\\b(api[_-]?key|x-api-key|password|passwd|secret|client_secret|"
                    + "paymentMethodToken|payment_method_token|access_token|refresh_token)"
                    + "(\\s*[=:]\\s*)([^\\s,;}\\]\"]+)"
    );
    private static final Pattern PROVIDER_TOKEN_PATTERN = Pattern.compile(
            "\\b(?:pm|sk_live|sk_test|whsec|rk_live|rk_test)_[A-Za-z0-9_]{4,}\\b"
    );
    private static final Pattern URL_CREDENTIAL_PATTERN = Pattern.compile(
            "([a-zA-Z][a-zA-Z0-9+.-]*://[^/:\\s@]+:)([^@\\s/]+)(@)"
    );

    private SensitiveDataRedactor() {
    }

    public static String redact(String input) {
        if (input == null || input.isEmpty()) {
            return input;
        }
        String sanitized = BEARER_PATTERN.matcher(input).replaceAll("$1" + REDACTED);
        sanitized = JSON_SECRET_PATTERN.matcher(sanitized).replaceAll("$1" + REDACTED + "$3");
        sanitized = KV_SECRET_PATTERN.matcher(sanitized).replaceAll("$1$2" + REDACTED);
        sanitized = PROVIDER_TOKEN_PATTERN.matcher(sanitized).replaceAll(REDACTED);
        sanitized = URL_CREDENTIAL_PATTERN.matcher(sanitized).replaceAll("$1" + REDACTED + "$3");
        return sanitized;
    }

    public static String maskToken(String token) {
        if (token == null || token.isBlank()) {
            return REDACTED;
        }
        String trimmed = token.trim();
        if (trimmed.length() <= 6) {
            return REDACTED;
        }
        String suffix = trimmed.substring(trimmed.length() - 4);
        return "****" + suffix;
    }
}
