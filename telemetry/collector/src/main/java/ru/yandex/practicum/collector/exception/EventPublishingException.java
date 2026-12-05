package ru.yandex.practicum.collector.exception;

public class EventPublishingException extends RuntimeException {
    public EventPublishingException(String topic, String hubId, Throwable cause) {
        super("Не удалось отправить событие хаба " + hubId + " в топик " + topic, cause);
    }
}