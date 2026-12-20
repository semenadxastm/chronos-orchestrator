package io.chronos.server;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Entry point for the chronos server: gRPC task service, Postgres event store,
 * and Kafka task queue.
 */
@SpringBootApplication
public class ChronosServerApplication {

    public static void main(String[] args) {
        SpringApplication.run(ChronosServerApplication.class, args);
    }
}
