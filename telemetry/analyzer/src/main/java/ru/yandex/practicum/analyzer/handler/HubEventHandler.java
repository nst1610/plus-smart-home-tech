package ru.yandex.practicum.analyzer.handler;

public interface HubEventHandler<T> {
    Class<T> payloadType();

    void handle(String hubId, T payload);
}