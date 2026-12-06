package ru.yandex.practicum.collector.handler.sensor;

import java.util.concurrent.CompletableFuture;
import ru.yandex.practicum.grpc.telemetry.event.SensorEventProto;

public interface SensorEventHandler {
    SensorEventProto.PayloadCase getMessageType();

    CompletableFuture<Void> handle(SensorEventProto event);
}