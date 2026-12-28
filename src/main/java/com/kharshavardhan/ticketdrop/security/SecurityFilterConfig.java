package com.kharshavardhan.ticketdrop.security;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.kharshavardhan.ticketdrop.config.RateLimitProperties;
import com.kharshavardhan.ticketdrop.config.SecurityProperties;
import java.time.Clock;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.Ordered;

@Configuration
public class SecurityFilterConfig {

    @Bean
    public FilterRegistrationBean<ApiKeyAuthFilter> apiKeyAuthFilterRegistration(
            SecurityProperties securityProperties,
            ObjectMapper objectMapper,
            Clock clock
    ) {
        FilterRegistrationBean<ApiKeyAuthFilter> registration = new FilterRegistrationBean<>();
        registration.setFilter(new ApiKeyAuthFilter(securityProperties, objectMapper, clock));
        registration.addUrlPatterns("/*");
        registration.setOrder(Ordered.HIGHEST_PRECEDENCE + 10);
        return registration;
    }

    @Bean
    public FilterRegistrationBean<RateLimitFilter> rateLimitFilterRegistration(
            RateLimiterService rateLimiterService,
            RateLimitProperties rateLimitProperties,
            ObjectMapper objectMapper,
            Clock clock
    ) {
        FilterRegistrationBean<RateLimitFilter> registration = new FilterRegistrationBean<>();
        registration.setFilter(new RateLimitFilter(rateLimiterService, rateLimitProperties, objectMapper, clock));
        registration.addUrlPatterns("/*");
        registration.setOrder(Ordered.HIGHEST_PRECEDENCE + 20);
        return registration;
    }
}
