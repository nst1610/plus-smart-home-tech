package ru.yandex.practicum.collector.service;

import java.util.concurrent.CompletableFuture;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import ru.yandex.practicum.collector.config.KafkaTopics;
import ru.yandex.practicum.collector.kafka.EventProducer;
import ru.yandex.practicum.collector.mapper.EventMapper;
import ru.yandex.practicum.collector.model.hub.HubEvent;
import ru.yandex.practicum.collector.model.sensor.SensorEvent;

@Service
@RequiredArgsConstructor
public class CollectorService {
    private final EventProducer producer;
    private final KafkaTopics topics;
    private final EventMapper mapper;

    public CompletableFuture<Void> collect(SensorEvent event) {
        return producer.send(topics.sensors(), event.getHubId(), event.getTimestamp(), mapper.toAvro(event));
    }

    public CompletableFuture<Void> collect(HubEvent event) {
        return producer.send(topics.hubs(), event.getHubId(), event.getTimestamp(), mapper.toAvro(event));
    }
}