package com.kharshavardhan.ticketdrop.observability;

import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.classic.spi.IThrowableProxy;
import ch.qos.logback.core.LayoutBase;
import java.time.Instant;
import java.util.Map;

public class StructuredJsonLogLayout extends LayoutBase<ILoggingEvent> {

    private String serviceName = "ticket-drop-saga-engine";

    public void setServiceName(String serviceName) {
        if (serviceName != null && !serviceName.isBlank()) {
            this.serviceName = serviceName;
        }
    }

    @Override
    public String doLayout(ILoggingEvent event) {
        StringBuilder sb = new StringBuilder(256);
        sb.append('{');
        appendField(sb, "timestamp", Instant.ofEpochMilli(event.getTimeStamp()).toString(), true);
        appendField(sb, "level", event.getLevel().toString(), false);
        appendField(sb, "service", serviceName, false);
        appendField(sb, "logger", event.getLoggerName(), false);
        appendField(sb, "thread", event.getThreadName(), false);

        Map<String, String> mdc = event.getMDCPropertyMap();
        if (mdc != null) {
            String requestId = mdc.get("requestId");
            if (requestId != null && !requestId.isBlank()) {
                appendField(sb, "requestId", requestId, false);
            }
            String tenantId = mdc.get("tenantId");
            if (tenantId != null && !tenantId.isBlank()) {
                appendField(sb, "tenantId", tenantId, false);
            }
        }

        String safeMessage = SensitiveDataRedactor.redact(event.getFormattedMessage());
        appendField(sb, "message", safeMessage, false);

        IThrowableProxy throwable = event.getThrowableProxy();
        if (throwable != null) {
            appendField(sb, "exceptionClass", throwable.getClassName(), false);
            String safeErr = SensitiveDataRedactor.redact(throwable.getMessage());
            if (safeErr != null) {
                appendField(sb, "exceptionMessage", safeErr, false);
            }
        }

        sb.append('}').append(System.lineSeparator());
        return sb.toString();
    }

    private void appendField(StringBuilder sb, String key, String value, boolean first) {
        if (!first) {
            sb.append(',');
        }
        sb.append('"');
        escapeJson(sb, key);
        sb.append("\":");
        if (value == null) {
            sb.append("null");
        } else {
            sb.append('"');
            escapeJson(sb, value);
            sb.append('"');
        }
    }

    private void escapeJson(StringBuilder sb, String input) {
        for (int i = 0; i < input.length(); i++) {
            char ch = input.charAt(i);
            switch (ch) {
                case '"' -> sb.append("\\\"");
                case '\\' -> sb.append("\\\\");
                case '\b' -> sb.append("\\b");
                case '\f' -> sb.append("\\f");
                case '\n' -> sb.append("\\n");
                case '\r' -> sb.append("\\r");
                case '\t' -> sb.append("\\t");
                default -> {
                    if (ch < 0x20) {
                        sb.append(String.format("\\u%04x", (int) ch));
                    } else {
                        sb.append(ch);
                    }
                }
            }
        }
    }
}
