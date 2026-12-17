package ru.yandex.practicum.analyzer.kafka;

import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.analyzer.service.HubEventService;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;

@Component
@RequiredArgsConstructor
public class HubEventProcessor implements Runnable {
    private final KafkaPoller<HubEventAvro> poller;
    private final HubEventService service;

    @Override
    public void run() {
        poller.run(service::handle);
    }
}