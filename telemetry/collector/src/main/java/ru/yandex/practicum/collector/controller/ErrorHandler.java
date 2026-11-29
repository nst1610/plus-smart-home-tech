package ru.yandex.practicum.collector.controller;

import lombok.extern.slf4j.Slf4j;
import ru.yandex.practicum.collector.exception.EventPublishingException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

@Slf4j
@RestControllerAdvice
public class ErrorHandler {
    @ExceptionHandler(EventPublishingException.class)
    public ProblemDetail handlePublishingException(EventPublishingException exception) {
        log.error("Не удалось записать событие в Kafka", exception);
        return ProblemDetail.forStatusAndDetail(HttpStatus.SERVICE_UNAVAILABLE, "Не удалось сохранить событие в Kafka");
    }
}