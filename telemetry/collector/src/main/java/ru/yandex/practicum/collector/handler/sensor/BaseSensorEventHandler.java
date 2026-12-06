package ru.yandex.practicum.collector.handler.sensor;

import com.google.protobuf.Timestamp;
import java.time.Instant;
import java.util.concurrent.CompletableFuture;
import lombok.extern.slf4j.Slf4j;
import org.apache.avro.specific.SpecificRecordBase;
import ru.yandex.practicum.collector.config.KafkaTopics;
import ru.yandex.practicum.collector.kafka.EventProducer;
import ru.yandex.practicum.grpc.telemetry.event.SensorEventProto;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;

import static ru.yandex.practicum.collector.handler.EventValidation.requireId;

@Slf4j
public abstract class BaseSensorEventHandler<T extends SpecificRecordBase> implements SensorEventHandler {
    private final EventProducer producer;
    private final String topic;

    protected BaseSensorEventHandler(EventProducer producer, KafkaTopics topics) {
        this.producer = producer;
        this.topic = topics.sensors();
    }

    @Override
    public final CompletableFuture<Void> handle(SensorEventProto event) {
        requireId(event.getId(), "id");
        requireId(event.getHubId(), "hub_id");
        var timestamp = toInstant(event.getTimestamp());
        log.debug("Принято событие датчика: type={}, hubId={}, sensorId={}, timestamp={}",
                event.getPayloadCase(), event.getHubId(), event.getId(), timestamp);
        var avro = new SensorEventAvro(event.getId(), event.getHubId(), timestamp, mapToAvro(event));
        return producer.send(topic, event.getHubId(), timestamp, avro);
    }

    protected abstract T mapToAvro(SensorEventProto event);

    private static Instant toInstant(Timestamp timestamp) {
        return Instant.ofEpochSecond(timestamp.getSeconds(), timestamp.getNanos());
    }
}