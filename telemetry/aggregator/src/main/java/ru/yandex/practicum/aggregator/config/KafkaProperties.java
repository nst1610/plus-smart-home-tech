package ru.yandex.practicum.aggregator.config;

import jakarta.validation.constraints.NotBlank;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

@Validated
@ConfigurationProperties(prefix = "aggregator.kafka")
public record KafkaProperties(@NotBlank String bootstrapServers, @NotBlank String groupId) {
}