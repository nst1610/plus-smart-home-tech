package ru.yandex.practicum.collector.config;

import jakarta.validation.constraints.NotBlank;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

@Validated
@ConfigurationProperties(prefix = "collector.kafka")
public record KafkaProperties(@NotBlank String bootstrapServers) {
}