package ru.yandex.practicum.analyzer.analysis;

import java.time.Instant;
import java.util.Comparator;
import java.util.List;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.analyzer.entity.Condition;
import ru.yandex.practicum.analyzer.entity.Scenario;
import ru.yandex.practicum.analyzer.entity.ScenarioAction;
import ru.yandex.practicum.analyzer.entity.ScenarioCondition;
import ru.yandex.practicum.kafka.telemetry.event.SensorStateAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;

@Component
@RequiredArgsConstructor
public class ScenarioAnalyzer {
    private final SensorValueExtractor values;

    public List<DeviceActionCommand> analyze(SensorsSnapshotAvro snapshot, List<Scenario> scenarios) {
        return scenarios.stream()
                .filter(scenario -> !scenario.getConditions().isEmpty())
                .filter(scenario -> scenario.getConditions().stream().allMatch(rule -> matches(snapshot, rule)))
                .sorted(Comparator.comparing(Scenario::getId))
                .flatMap(scenario -> scenario.getActions().stream()
                        .sorted(Comparator.comparing(rule -> rule.getAction().getId()))
                        .map(rule -> toCommand(scenario, rule, snapshot.getTimestamp())))
                .toList();
    }

    private boolean matches(SensorsSnapshotAvro snapshot, ScenarioCondition rule) {
        SensorStateAvro state = snapshot.getSensorsState().get(rule.getSensor().getId());
        Condition condition = rule.getCondition();
        if (state == null || condition.getValue() == null) {
            return false;
        }
        Integer reading = values.extract(condition.getType(), state.getData());
        if (reading == null) {
            return false;
        }
        return switch (condition.getOperation()) {
            case EQUALS -> reading.equals(condition.getValue());
            case GREATER_THAN -> reading > condition.getValue();
            case LOWER_THAN -> reading < condition.getValue();
        };
    }

    private DeviceActionCommand toCommand(Scenario scenario, ScenarioAction rule, Instant timestamp) {
        var action = rule.getAction();
        return new DeviceActionCommand(scenario.getHubId(), scenario.getName(), rule.getSensor().getId(),
                action.getType(), action.getValue(), timestamp);
    }
}