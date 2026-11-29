package ru.yandex.practicum.collector.kafka;

import java.time.Instant;
import java.util.concurrent.CompletableFuture;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.avro.specific.SpecificRecordBase;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.collector.exception.EventPublishingException;

@Slf4j
@Component
@RequiredArgsConstructor
public class EventProducer {
    private final KafkaTemplate<String, SpecificRecordBase> kafkaTemplate;

    public CompletableFuture<Void> send(String topic, String hubId, Instant timestamp, SpecificRecordBase event) {
        var record = new ProducerRecord<>(topic, null, timestamp.toEpochMilli(), hubId, event);
        log.debug("Отправка события в Kafka: topic={}, hubId={}, timestamp={}, schema={}",
                topic, hubId, timestamp, event.getSchema().getName());
        try {
            return kafkaTemplate.send(record).handle((result, failure) -> {
                if (failure != null) {
                    throw new EventPublishingException(topic, hubId, failure);
                }
                var metadata = result.getRecordMetadata();
                log.debug("Событие записано в Kafka: topic={}, hubId={}, timestamp={}, schema={}, partition={}, offset={}",
                        metadata.topic(), hubId, timestamp, event.getSchema().getName(),
                        metadata.partition(), metadata.offset());
                return null;
            });
        } catch (RuntimeException failure) {
            throw new EventPublishingException(topic, hubId, failure);
        }
    }
}