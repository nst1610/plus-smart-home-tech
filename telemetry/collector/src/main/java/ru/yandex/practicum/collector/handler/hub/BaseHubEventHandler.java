package ru.yandex.practicum.collector.handler.hub;

import com.google.protobuf.Timestamp;
import java.time.Instant;
import java.util.concurrent.CompletableFuture;
import lombok.extern.slf4j.Slf4j;
import org.apache.avro.specific.SpecificRecordBase;
import ru.yandex.practicum.collector.config.KafkaTopics;
import ru.yandex.practicum.collector.kafka.EventProducer;
import ru.yandex.practicum.grpc.telemetry.event.HubEventProto;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;

import static ru.yandex.practicum.collector.handler.EventValidation.requireId;

@Slf4j
public abstract class BaseHubEventHandler<T extends SpecificRecordBase> implements HubEventHandler {
    private final EventProducer producer;
    private final String topic;

    protected BaseHubEventHandler(EventProducer producer, KafkaTopics topics) {
        this.producer = producer;
        this.topic = topics.hubs();
    }

    @Override
    public final CompletableFuture<Void> handle(HubEventProto event) {
        requireId(event.getHubId(), "hub_id");
        var timestamp = toInstant(event.getTimestamp());
        log.debug("Принято событие хаба: type={}, hubId={}, timestamp={}",
                event.getPayloadCase(), event.getHubId(), timestamp);
        var avro = new HubEventAvro(event.getHubId(), timestamp, mapToAvro(event));
        return producer.send(topic, event.getHubId(), timestamp, avro);
    }

    protected abstract T mapToAvro(HubEventProto event);

    private static Instant toInstant(Timestamp timestamp) {
        return Instant.ofEpochSecond(timestamp.getSeconds(), timestamp.getNanos());
    }
}