package ru.yandex.practicum.analyzer.service;

import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.yandex.practicum.analyzer.handler.HubEventHandler;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;

@Service
public class HubEventServiceImpl implements HubEventService {
    private final Map<Class<?>, HubEventHandler<?>> handlersByType;

    public HubEventServiceImpl(List<HubEventHandler<?>> handlers) {
        handlersByType = handlers.stream()
                .collect(Collectors.toUnmodifiableMap(HubEventHandler::payloadType, Function.identity()));
    }

    @Override
    @Transactional
    public void handle(HubEventAvro event) {
        Object payload = event.getPayload();
        HubEventHandler<?> handler = handlersByType.get(payload.getClass());
        if (handler == null) {
            throw new IllegalArgumentException("Неизвестное событие хаба " + event.getHubId());
        }
        dispatch(handler, event.getHubId(), payload);
    }

    private <T> void dispatch(HubEventHandler<T> handler, String hubId, Object payload) {
        handler.handle(hubId, handler.payloadType().cast(payload));
    }
}