package com.kharshavardhan.ticketdrop.observability;

import com.kharshavardhan.ticketdrop.hold.HoldController;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.web.filter.OncePerRequestFilter;

public class RequestMdcFilter extends OncePerRequestFilter {

    public static final String HEADER_REQUEST_ID = "X-Request-Id";

    private static final Logger LOGGER = LoggerFactory.getLogger(RequestMdcFilter.class);

    @Override
    protected void doFilterInternal(
            HttpServletRequest request,
            HttpServletResponse response,
            FilterChain filterChain
    ) throws ServletException, IOException {
        String requestId = request.getHeader(HEADER_REQUEST_ID);
        if (requestId == null || requestId.isBlank() || requestId.length() > 64) {
            requestId = UUID.randomUUID().toString();
        } else {
            requestId = requestId.trim();
        }
        String tenantId = request.getHeader(HoldController.HEADER_TENANT_ID);

        MDC.put("requestId", requestId);
        if (tenantId != null && !tenantId.isBlank() && tenantId.length() <= 64) {
            MDC.put("tenantId", tenantId.trim());
        }
        response.setHeader(HEADER_REQUEST_ID, requestId);

        long startNanos = System.nanoTime();
        try {
            filterChain.doFilter(request, response);
        } finally {
            long durationMs = (System.nanoTime() - startNanos) / 1_000_000L;
            LOGGER.info("HTTP {} {} -> status={} durationMs={}",
                    request.getMethod(),
                    request.getRequestURI(),
                    response.getStatus(),
                    durationMs);
            MDC.remove("requestId");
            MDC.remove("tenantId");
        }
    }
}
