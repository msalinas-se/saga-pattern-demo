package com.example.saga;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling  // needed for the Outbox poller
public class SagaPatternApplication {
    public static void main(String[] args) {
        SpringApplication.run(SagaPatternApplication.class, args);
    }
}
