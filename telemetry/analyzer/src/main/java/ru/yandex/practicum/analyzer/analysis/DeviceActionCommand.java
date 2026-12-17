package ru.yandex.practicum.analyzer.analysis;

import java.time.Instant;
import ru.yandex.practicum.kafka.telemetry.event.ActionTypeAvro;

public record DeviceActionCommand(
        String hubId,
        String scenarioName,
        String sensorId,
        ActionTypeAvro type,
        Integer value,
        Instant timestamp
) {
}