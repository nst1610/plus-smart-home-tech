package ru.yandex.practicum.collector.kafka;

import java.time.Instant;
import java.util.concurrent.CompletableFuture;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.avro.specific.SpecificRecordBase;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.collector.exception.EventPublishingException;

@Slf4j
@Component
@RequiredArgsConstructor
public class EventProducer {
    private final Producer<String, SpecificRecordBase> producer;

    public CompletableFuture<Void> send(String topic, String hubId, Instant timestamp, SpecificRecordBase event) {
        var record = new ProducerRecord<>(topic, null, timestamp.toEpochMilli(), hubId, event);
        log.debug("Отправка события в Kafka: topic={}, hubId={}, timestamp={}, schema={}",
                topic, hubId, timestamp, event.getSchema().getName());
        CompletableFuture<Void> result = new CompletableFuture<>();
        try {
            producer.send(record, (metadata, failure) -> {
                if (failure != null) {
                    result.completeExceptionally(new EventPublishingException(topic, hubId, failure));
                } else {
                    log.debug("Событие записано в Kafka: topic={}, hubId={}, timestamp={}, schema={}, partition={}, offset={}",
                            metadata.topic(), hubId, timestamp, event.getSchema().getName(),
                            metadata.partition(), metadata.offset());
                    result.complete(null);
                }
            });
        } catch (RuntimeException failure) {
            throw new EventPublishingException(topic, hubId, failure);
        }
        return result;
    }
}