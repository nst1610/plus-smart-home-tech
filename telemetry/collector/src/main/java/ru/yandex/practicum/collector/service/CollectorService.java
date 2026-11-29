package ru.yandex.practicum.collector.service;

import java.util.concurrent.CompletableFuture;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import ru.yandex.practicum.collector.config.KafkaTopics;
import ru.yandex.practicum.collector.kafka.EventProducer;
import ru.yandex.practicum.collector.mapper.EventMapper;
import ru.yandex.practicum.collector.model.hub.HubEvent;
import ru.yandex.practicum.collector.model.sensor.SensorEvent;

@Slf4j
@Service
@RequiredArgsConstructor
public class CollectorService {
    private final EventProducer producer;
    private final KafkaTopics topics;
    private final EventMapper mapper;

    public CompletableFuture<Void> collect(SensorEvent event) {
        log.debug("Принято событие датчика: type={}, hubId={}, sensorId={}, timestamp={}",
                event.getType(), event.getHubId(), event.getId(), event.getTimestamp());
        return producer.send(topics.sensors(), event.getHubId(), event.getTimestamp(), mapper.toAvro(event));
    }

    public CompletableFuture<Void> collect(HubEvent event) {
        log.debug("Принято событие хаба: type={}, hubId={}, timestamp={}",
                event.getType(), event.getHubId(), event.getTimestamp());
        return producer.send(topics.hubs(), event.getHubId(), event.getTimestamp(), mapper.toAvro(event));
    }
}