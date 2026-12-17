package ru.yandex.practicum.analyzer.kafka;

import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.analyzer.service.HubRouterClient;
import ru.yandex.practicum.analyzer.service.ScenarioEvaluator;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;

@Component
@RequiredArgsConstructor
public class SnapshotProcessor {
    private final KafkaPoller<SensorsSnapshotAvro> poller;
    private final ScenarioEvaluator evaluator;
    private final HubRouterClient hubRouter;

    public void start() {
        poller.run(snapshot -> evaluator.evaluate(snapshot).forEach(hubRouter::send));
    }
}