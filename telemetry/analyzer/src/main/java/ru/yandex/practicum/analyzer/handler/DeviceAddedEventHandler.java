package ru.yandex.practicum.analyzer.handler;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.analyzer.entity.Sensor;
import ru.yandex.practicum.analyzer.repository.SensorRepository;
import ru.yandex.practicum.kafka.telemetry.event.DeviceAddedEventAvro;

@Slf4j
@Component
@RequiredArgsConstructor
public class DeviceAddedEventHandler implements HubEventHandler<DeviceAddedEventAvro> {
    private final SensorRepository sensors;

    @Override
    public Class<DeviceAddedEventAvro> payloadType() {
        return DeviceAddedEventAvro.class;
    }

    @Override
    public void handle(String hubId, DeviceAddedEventAvro event) {
        Sensor sensor = sensors.findById(event.getId()).orElse(null);
        if (sensor == null) {
            sensors.save(new Sensor(event.getId(), hubId));
        } else if (!hubId.equals(sensor.getHubId())) {
            log.warn("Устройство {} уже зарегистрировано в другом хабе", event.getId());
        }
    }
}