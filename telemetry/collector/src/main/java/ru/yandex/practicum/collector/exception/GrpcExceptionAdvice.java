package ru.yandex.practicum.collector.exception;

import io.grpc.Status;
import lombok.extern.slf4j.Slf4j;
import net.devh.boot.grpc.server.advice.GrpcAdvice;
import net.devh.boot.grpc.server.advice.GrpcExceptionHandler;

@Slf4j
@GrpcAdvice
public class GrpcExceptionAdvice {
    @GrpcExceptionHandler(IllegalArgumentException.class)
    public Status handleInvalidArgument(IllegalArgumentException exception) {
        log.warn("Некорректное событие: {}", exception.getMessage());
        return Status.INVALID_ARGUMENT.withDescription(exception.getMessage()).withCause(exception);
    }

    @GrpcExceptionHandler(EventPublishingException.class)
    public Status handlePublishingException(EventPublishingException exception) {
        log.error("Ошибка записи события в Kafka", exception);
        return Status.UNAVAILABLE.withDescription(exception.getMessage()).withCause(exception);
    }

    @GrpcExceptionHandler(Exception.class)
    public Status handleUnexpectedException(Exception exception) {
        log.error("Непредвиденная ошибка обработки события", exception);
        return Status.INTERNAL.withDescription(exception.getMessage()).withCause(exception);
    }
}