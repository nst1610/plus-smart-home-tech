package ru.yandex.practicum.analyzer.handler;

import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.analyzer.repository.SensorRepository;
import ru.yandex.practicum.analyzer.service.ScenarioService;
import ru.yandex.practicum.kafka.telemetry.event.DeviceRemovedEventAvro;

@Component
@RequiredArgsConstructor
public class DeviceRemovedEventHandler implements HubEventHandler<DeviceRemovedEventAvro> {
    private final SensorRepository sensors;
    private final ScenarioService scenarios;

    @Override
    public Class<DeviceRemovedEventAvro> payloadType() {
        return DeviceRemovedEventAvro.class;
    }

    @Override
    public void handle(String hubId, DeviceRemovedEventAvro event) {
        sensors.findByIdAndHubId(event.getId(), hubId).ifPresent(sensor -> {
            scenarios.deleteByDevice(hubId, sensor.getId());
            sensors.delete(sensor);
        });
    }
}