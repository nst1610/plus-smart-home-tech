package ru.yandex.practicum.collector.handler;

public final class EventValidation {
    private EventValidation() {
    }

    public static void requireId(String value, String field) {
        if (value.isBlank()) {
            throw new IllegalArgumentException("Не задано поле " + field);
        }
    }
}