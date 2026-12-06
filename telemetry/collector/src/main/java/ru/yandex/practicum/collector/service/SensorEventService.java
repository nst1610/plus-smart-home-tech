package ru.yandex.practicum.collector.service;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.springframework.stereotype.Service;
import ru.yandex.practicum.collector.handler.sensor.SensorEventHandler;
import ru.yandex.practicum.grpc.telemetry.event.SensorEventProto;

@Service
public class SensorEventService {
    private final Map<SensorEventProto.PayloadCase, SensorEventHandler> handlers;

    public SensorEventService(Set<SensorEventHandler> handlers) {
        this.handlers = handlers.stream().collect(Collectors.toUnmodifiableMap(
                SensorEventHandler::getMessageType, Function.identity()));
    }

    public CompletableFuture<Void> collect(SensorEventProto event) {
        var handler = handlers.get(event.getPayloadCase());
        if (handler == null) {
            throw new IllegalArgumentException("Не найден обработчик события: " + event.getPayloadCase());
        }
        return handler.handle(event);
    }
}