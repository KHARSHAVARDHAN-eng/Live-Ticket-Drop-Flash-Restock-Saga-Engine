package com.kharshavardhan.ticketdrop;

import com.kharshavardhan.ticketdrop.config.HealthProperties;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;

@SpringBootApplication
@EnableConfigurationProperties(HealthProperties.class)
public class TicketDropSagaEngineApplication {

    public static void main(String[] args) {
        SpringApplication.run(TicketDropSagaEngineApplication.class, args);
    }
}
