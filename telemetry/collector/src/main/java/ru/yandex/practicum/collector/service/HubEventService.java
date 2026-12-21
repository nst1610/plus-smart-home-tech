package ru.yandex.practicum.collector.service;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.springframework.stereotype.Service;
import ru.yandex.practicum.collector.handler.hub.HubEventHandler;
import ru.yandex.practicum.grpc.telemetry.event.HubEventProto;

@Service
public class HubEventService {
    private final Map<HubEventProto.PayloadCase, HubEventHandler> handlers;

    public HubEventService(Set<HubEventHandler> handlers) {
        this.handlers = handlers.stream().collect(Collectors.toUnmodifiableMap(
                HubEventHandler::getMessageType, Function.identity()));
    }

    public CompletableFuture<Void> collect(HubEventProto event) {
        var handler = handlers.get(event.getPayloadCase());
        if (handler == null) {
            throw new IllegalArgumentException("Не найден обработчик события: " + event.getPayloadCase());
        }
        return handler.handle(event);
    }
}