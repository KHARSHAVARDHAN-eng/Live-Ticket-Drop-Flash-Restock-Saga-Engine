package com.kharshavardhan.ticketdrop;

import com.kharshavardhan.ticketdrop.config.HealthProperties;
import com.kharshavardhan.ticketdrop.config.HoldProperties;
import com.kharshavardhan.ticketdrop.config.OutboxProperties;
import com.kharshavardhan.ticketdrop.config.RateLimitProperties;
import com.kharshavardhan.ticketdrop.config.SagaProperties;
import com.kharshavardhan.ticketdrop.config.SecurityProperties;
import com.kharshavardhan.ticketdrop.config.SweeperProperties;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
@EnableConfigurationProperties({
    HealthProperties.class,
    HoldProperties.class,
    SweeperProperties.class,
    SagaProperties.class,
    OutboxProperties.class,
    SecurityProperties.class,
    RateLimitProperties.class
})
public class TicketDropSagaEngineApplication {

    public static void main(String[] args) {
        SpringApplication.run(TicketDropSagaEngineApplication.class, args);
    }
}
