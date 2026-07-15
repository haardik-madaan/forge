package com.forge.api;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

import org.springframework.boot.autoconfigure.domain.EntityScan;
import org.springframework.data.jpa.repository.config.EnableJpaRepositories;

/**
 * Forge Control Plane — main entry point.
 *
 * <p>This module wires together all layers:</p>
 * <ul>
 *   <li>forge-core: domain model</li>
 *   <li>forge-application: use cases</li>
 *   <li>forge-infrastructure: JPA, Kafka, Redis adapters</li>
 *   <li>forge-api: HTTP controllers, security, metrics</li>
 *   <li>forge-worker-sdk: SDK configuration</li>
 * </ul>
 */
@SpringBootApplication(scanBasePackages = {
        "com.forge.api",
        "com.forge.application",
        "com.forge.infrastructure"
})
@EnableJpaRepositories(basePackages = "com.forge.infrastructure.persistence.jpa")
@EntityScan(basePackages = "com.forge.infrastructure.persistence.entity")
@EnableScheduling
public class ForgeApplication {

    public static void main(String[] args) {
        SpringApplication.run(ForgeApplication.class, args);
    }
}
