package ru.yandex.practicum.analyzer.config;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.Deserializer;
import org.springframework.context.ApplicationListener;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.event.ContextClosedEvent;
import ru.yandex.practicum.analyzer.kafka.KafkaPoller;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;
import ru.yandex.practicum.kafka.telemetry.serialization.HubEventDeserializer;
import ru.yandex.practicum.kafka.telemetry.serialization.SensorsSnapshotDeserializer;

@Configuration
public class KafkaClientConfiguration {
    @Bean
    public KafkaPoller<HubEventAvro> hubEventConsumer(KafkaProperties properties) {
        return consumer(properties, properties.hubEvents(), new HubEventDeserializer());
    }

    @Bean
    public KafkaPoller<SensorsSnapshotAvro> snapshotConsumer(KafkaProperties properties) {
        return consumer(properties, properties.snapshots(), new SensorsSnapshotDeserializer());
    }

    @Bean
    public ApplicationListener<ContextClosedEvent> kafkaShutdown(List<KafkaPoller<?>> consumers) {
        return event -> {
            consumers.forEach(KafkaPoller::stop);
            consumers.forEach(KafkaPoller::awaitClose);
        };
    }

    private <T> KafkaPoller<T> consumer(KafkaProperties properties, KafkaProperties.Subscription subscription,
                                       Deserializer<T> deserializer) {
        Map<String, Object> config = new HashMap<>(subscription.properties());
        config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, properties.bootstrapServers());
        config.put(ConsumerConfig.GROUP_ID_CONFIG, subscription.groupId());
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        return new KafkaPoller<>(config, subscription.topic(), subscription.pollTimeout(), deserializer);
    }
}