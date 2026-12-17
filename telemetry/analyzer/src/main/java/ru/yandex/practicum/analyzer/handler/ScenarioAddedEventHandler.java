package ru.yandex.practicum.analyzer.handler;

import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.analyzer.entity.Action;
import ru.yandex.practicum.analyzer.entity.Condition;
import ru.yandex.practicum.analyzer.entity.Scenario;
import ru.yandex.practicum.analyzer.repository.SensorRepository;
import ru.yandex.practicum.analyzer.service.ScenarioService;
import ru.yandex.practicum.kafka.telemetry.event.DeviceActionAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioConditionAvro;

@Slf4j
@Component
@RequiredArgsConstructor
public class ScenarioAddedEventHandler implements HubEventHandler<ScenarioAddedEventAvro> {
    private final SensorRepository sensors;
    private final ScenarioService scenarios;

    @Override
    public Class<ScenarioAddedEventAvro> payloadType() {
        return ScenarioAddedEventAvro.class;
    }

    @Override
    public void handle(String hubId, ScenarioAddedEventAvro event) {
        Set<String> sensorIds = Stream.concat(
                event.getConditions().stream().map(ScenarioConditionAvro::getSensorId),
                event.getActions().stream().map(DeviceActionAvro::getSensorId)
        ).collect(Collectors.toSet());
        if (!sensorIds.isEmpty() && sensors.countByHubIdAndIdIn(hubId, sensorIds) != sensorIds.size()) {
            log.warn("Сценарий {} хаба {} содержит устройства, отсутствующие в этом хабе", event.getName(), hubId);
            return;
        }
        Scenario scenario = scenarios.prepareReplacement(hubId, event.getName());
        for (ScenarioConditionAvro source : event.getConditions()) {
            Integer value = switch (source.getValue()) {
                case null -> null;
                case Integer number -> number;
                case Boolean flag -> flag ? 1 : 0;
                default -> throw new IllegalArgumentException("Недопустимое значение условия " + source.getValue());
            };
            var condition = new Condition(source.getType(), source.getOperation(), value);
            scenarios.addCondition(scenario, sensors.getReferenceById(source.getSensorId()), condition);
        }
        for (DeviceActionAvro source : event.getActions()) {
            var action = new Action(source.getType(), source.getValue());
            scenarios.addAction(scenario, sensors.getReferenceById(source.getSensorId()), action);
        }
    }
}