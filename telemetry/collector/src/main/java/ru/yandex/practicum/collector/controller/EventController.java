package ru.yandex.practicum.collector.controller;

import com.google.protobuf.Empty;
import io.grpc.stub.StreamObserver;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.function.Supplier;
import lombok.RequiredArgsConstructor;
import net.devh.boot.grpc.server.service.GrpcService;
import ru.yandex.practicum.collector.service.HubEventService;
import ru.yandex.practicum.collector.service.SensorEventService;
import ru.yandex.practicum.grpc.telemetry.collector.CollectorControllerGrpc.CollectorControllerImplBase;
import ru.yandex.practicum.grpc.telemetry.event.HubEventProto;
import ru.yandex.practicum.grpc.telemetry.event.SensorEventProto;

@GrpcService
@RequiredArgsConstructor
public class EventController extends CollectorControllerImplBase {
    private final SensorEventService sensorEventService;
    private final HubEventService hubEventService;

    @Override
    public void collectSensorEvent(SensorEventProto request, StreamObserver<Empty> responseObserver) {
        collect(() -> sensorEventService.collect(request), responseObserver);
    }

    @Override
    public void collectHubEvent(HubEventProto request, StreamObserver<Empty> responseObserver) {
        collect(() -> hubEventService.collect(request), responseObserver);
    }

    private void collect(Supplier<CompletableFuture<Void>> operation, StreamObserver<Empty> observer) {
        CompletableFuture<Void> result;
        try {
            result = operation.get();
        } catch (Exception failure) {
            onError(observer, failure);
            return;
        }
        result.whenComplete((ignored, failure) -> {
            if (failure != null) {
                onError(observer, failure);
            } else {
                observer.onNext(Empty.getDefaultInstance());
                observer.onCompleted();
            }
        });
    }

    private void onError(StreamObserver<Empty> observer, Throwable failure) {
        while (failure instanceof CompletionException && failure.getCause() != null) {
            failure = failure.getCause();
        }
        observer.onError(failure);
    }
}