package ru.yandex.practicum.collector.handler.hub;

import java.util.concurrent.CompletableFuture;
import ru.yandex.practicum.grpc.telemetry.event.HubEventProto;

public interface HubEventHandler {
    HubEventProto.PayloadCase getMessageType();

    CompletableFuture<Void> handle(HubEventProto event);
}