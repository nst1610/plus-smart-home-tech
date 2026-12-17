package ru.yandex.practicum.analyzer.config;

import java.time.Duration;
import java.util.Map;
import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties("analyzer.kafka")
public record KafkaProperties(String bootstrapServers, Subscription hubEvents, Subscription snapshots) {
    public record Subscription(String topic, String groupId, Duration pollTimeout, Map<String, String> properties) {
    }
}