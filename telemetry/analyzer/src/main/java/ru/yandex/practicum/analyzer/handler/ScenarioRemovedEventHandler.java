package ru.yandex.practicum.analyzer.handler;

import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.analyzer.service.ScenarioService;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioRemovedEventAvro;

@Component
@RequiredArgsConstructor
public class ScenarioRemovedEventHandler implements HubEventHandler<ScenarioRemovedEventAvro> {
    private final ScenarioService scenarios;

    @Override
    public Class<ScenarioRemovedEventAvro> payloadType() {
        return ScenarioRemovedEventAvro.class;
    }

    @Override
    public void handle(String hubId, ScenarioRemovedEventAvro event) {
        scenarios.deleteByName(hubId, event.getName());
    }
}