package com.forge.infrastructure.messaging.kafka;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;

/**
 * Declares all Forge Kafka topics. Topics are created on application startup
 * if they do not already exist.
 *
 * <p>In production, {@code auto.create.topics.enable} is set to {@code false} on the brokers.
 * Topics must be pre-created by this configuration or by the Strimzi KafkaTopic CRD.
 * This bean handles local development and test environments.</p>
 */
@Slf4j
@Configuration
public class KafkaTopicConfig {

    // ─── Job Dispatch Topics (per priority) ──────────────────────────────────

    @Bean
    public NewTopic criticalJobsTopic() {
        return TopicBuilder.name("forge.jobs.critical")
                .partitions(12)
                .replicas(1)    // 1 in local dev; 3 in production
                .build();
    }

    @Bean
    public NewTopic highJobsTopic() {
        return TopicBuilder.name("forge.jobs.high")
                .partitions(24)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic normalJobsTopic() {
        return TopicBuilder.name("forge.jobs.normal")
                .partitions(48)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic lowJobsTopic() {
        return TopicBuilder.name("forge.jobs.low")
                .partitions(12)
                .replicas(1)
                .build();
    }

    // ─── DLQ Topics (per priority) ───────────────────────────────────────────

    @Bean
    public NewTopic criticalDlqTopic() {
        return TopicBuilder.name("forge.jobs.dlq.critical")
                .partitions(6)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic highDlqTopic() {
        return TopicBuilder.name("forge.jobs.dlq.high")
                .partitions(6)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic normalDlqTopic() {
        return TopicBuilder.name("forge.jobs.dlq.normal")
                .partitions(6)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic lowDlqTopic() {
        return TopicBuilder.name("forge.jobs.dlq.low")
                .partitions(6)
                .replicas(1)
                .build();
    }

    // ─── Event Topics ─────────────────────────────────────────────────────────

    @Bean
    public NewTopic jobLifecycleEventsTopic() {
        return TopicBuilder.name("forge.events.job-lifecycle")
                .partitions(12)
                .replicas(1)
                .build();
    }
}
