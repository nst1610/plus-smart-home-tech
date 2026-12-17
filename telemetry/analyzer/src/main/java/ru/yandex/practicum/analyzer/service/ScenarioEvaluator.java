package ru.yandex.practicum.analyzer.service;

import java.util.List;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;
import ru.yandex.practicum.analyzer.analysis.DeviceActionCommand;
import ru.yandex.practicum.analyzer.analysis.ScenarioAnalyzer;
import ru.yandex.practicum.analyzer.repository.ScenarioRepository;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;

@Service
@RequiredArgsConstructor
public class ScenarioEvaluator {
    private final ScenarioRepository scenarios;
    private final ScenarioAnalyzer analyzer;

    @Transactional(readOnly = true, isolation = Isolation.REPEATABLE_READ)
    public List<DeviceActionCommand> evaluate(SensorsSnapshotAvro snapshot) {
        return analyzer.analyze(snapshot, scenarios.findByHubId(snapshot.getHubId()));
    }
}