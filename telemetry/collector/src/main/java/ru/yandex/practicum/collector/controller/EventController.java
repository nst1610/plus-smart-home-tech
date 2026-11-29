package ru.yandex.practicum.collector.controller;

import java.util.concurrent.CompletableFuture;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import ru.yandex.practicum.collector.model.hub.HubEvent;
import ru.yandex.practicum.collector.model.sensor.SensorEvent;
import ru.yandex.practicum.collector.service.CollectorService;

@RestController
@RequestMapping("/events")
@RequiredArgsConstructor
public class EventController {
    private final CollectorService collector;

    @PostMapping("/sensors")
    public CompletableFuture<Void> collectSensorEvent(@Valid @RequestBody SensorEvent event) {
        return collector.collect(event);
    }

    @PostMapping("/hubs")
    public CompletableFuture<Void> collectHubEvent(@Valid @RequestBody HubEvent event) {
        return collector.collect(event);
    }
}