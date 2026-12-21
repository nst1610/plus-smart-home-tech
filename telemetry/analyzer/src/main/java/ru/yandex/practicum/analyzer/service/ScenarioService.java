package ru.yandex.practicum.analyzer.service;

import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import ru.yandex.practicum.analyzer.entity.Action;
import ru.yandex.practicum.analyzer.entity.Condition;
import ru.yandex.practicum.analyzer.entity.Scenario;
import ru.yandex.practicum.analyzer.entity.ScenarioAction;
import ru.yandex.practicum.analyzer.entity.ScenarioCondition;
import ru.yandex.practicum.analyzer.entity.Sensor;
import ru.yandex.practicum.analyzer.repository.ActionRepository;
import ru.yandex.practicum.analyzer.repository.ConditionRepository;
import ru.yandex.practicum.analyzer.repository.ScenarioActionRepository;
import ru.yandex.practicum.analyzer.repository.ScenarioConditionRepository;
import ru.yandex.practicum.analyzer.repository.ScenarioRepository;

@Service
@RequiredArgsConstructor
public class ScenarioService {
    private final ScenarioRepository scenarios;
    private final ConditionRepository conditions;
    private final ActionRepository actions;
    private final ScenarioConditionRepository scenarioConditions;
    private final ScenarioActionRepository scenarioActions;

    public Scenario prepareReplacement(String hubId, String name) {
        Scenario scenario = scenarios.findByHubIdAndName(hubId, name)
                .orElseGet(() -> scenarios.save(new Scenario(hubId, name)));
        clearRules(scenario);
        return scenario;
    }

    public void addCondition(Scenario scenario, Sensor sensor, Condition condition) {
        scenario.getConditions().add(new ScenarioCondition(scenario, sensor, conditions.save(condition)));
    }

    public void addAction(Scenario scenario, Sensor sensor, Action action) {
        scenario.getActions().add(new ScenarioAction(scenario, sensor, actions.save(action)));
    }

    public void deleteByName(String hubId, String name) {
        scenarios.findByHubIdAndName(hubId, name).ifPresent(this::deleteScenario);
    }

    public void deleteByDevice(String hubId, String sensorId) {
        scenarios.findByHubId(hubId).stream()
                .filter(scenario -> scenario.references(sensorId))
                .forEach(this::deleteScenario);
    }

    private void deleteScenario(Scenario scenario) {
        clearRules(scenario);
        scenarios.delete(scenario);
    }

    private void clearRules(Scenario scenario) {
        var oldConditions = scenario.getConditions().stream().map(ScenarioCondition::getCondition).toList();
        var oldActions = scenario.getActions().stream().map(ScenarioAction::getAction).toList();
        if (oldConditions.isEmpty() && oldActions.isEmpty()) {
            return;
        }
        scenario.getConditions().clear();
        scenario.getActions().clear();
        scenarios.flush();
        oldConditions.stream().distinct()
                .filter(condition -> !scenarioConditions.existsByCondition_Id(condition.getId()))
                .forEach(conditions::delete);
        oldActions.stream().distinct()
                .filter(action -> !scenarioActions.existsByAction_Id(action.getId()))
                .forEach(actions::delete);
    }
}