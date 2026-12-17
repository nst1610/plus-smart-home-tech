package ru.yandex.practicum.analyzer.service;

import com.google.protobuf.Timestamp;
import java.util.concurrent.TimeUnit;
import net.devh.boot.grpc.client.inject.GrpcClient;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import ru.yandex.practicum.analyzer.analysis.DeviceActionCommand;
import ru.yandex.practicum.grpc.telemetry.event.ActionTypeProto;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionProto;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionRequest;
import ru.yandex.practicum.grpc.telemetry.hubrouter.HubRouterControllerGrpc.HubRouterControllerBlockingStub;

@Service
public class HubRouterClient {
    private final HubRouterControllerBlockingStub client;
    private final long deadlineMs;

    public HubRouterClient(@GrpcClient("hub-router") HubRouterControllerBlockingStub client,
                           @Value("${analyzer.hub-router.deadline-ms}") long deadlineMs) {
        this.client = client;
        this.deadlineMs = deadlineMs;
    }

    public void send(DeviceActionCommand command) {
        var action = DeviceActionProto.newBuilder()
                .setSensorId(command.sensorId())
                .setType(ActionTypeProto.valueOf(command.type().name()));
        if (command.value() != null) {
            action.setValue(command.value());
        }
        var timestamp = Timestamp.newBuilder()
                .setSeconds(command.timestamp().getEpochSecond())
                .setNanos(command.timestamp().getNano());
        var request = DeviceActionRequest.newBuilder()
                .setHubId(command.hubId())
                .setScenarioName(command.scenarioName())
                .setAction(action)
                .setTimestamp(timestamp)
                .build();
        client.withDeadlineAfter(deadlineMs, TimeUnit.MILLISECONDS).handleDeviceAction(request);
    }
}