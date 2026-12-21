package ru.yandex.practicum.analyzer.kafka;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.StringDeserializer;

@Slf4j
@RequiredArgsConstructor
public class KafkaPoller<T> {
    private final Map<String, Object> config;
    private final String topic;
    private final Duration pollTimeout;
    private final Deserializer<T> valueDeserializer;

    private volatile boolean stopping;
    private KafkaConsumer<String, T> activeConsumer;

    public void run(Consumer<T> handler) {
        try {
            poll(handler);
        } catch (RuntimeException | Error failure) {
            log.error("Ошибка обработки топика {}, приложение будет остановлено", topic, failure);
            new Thread(() -> System.exit(1), "analyzer-shutdown").start();
        }
    }

    private void poll(Consumer<T> handler) {
        try (var consumer = new KafkaConsumer<>(config, new StringDeserializer(), valueDeserializer)) {
            synchronized (this) {
                if (stopping) {
                    return;
                }
                activeConsumer = consumer;
            }
            consumer.subscribe(List.of(topic));
            log.info("Начата обработка топика {}", topic);
            while (!stopping) {
                for (var record : consumer.poll(pollTimeout)) {
                    if (stopping) {
                        return;
                    }
                    if (record.value() != null) {
                        handler.accept(record.value());
                    }
                    commit(consumer, record);
                }
            }
        } catch (WakeupException e) {
            if (!stopping) {
                throw e;
            }
        } finally {
            synchronized (this) {
                activeConsumer = null;
                notifyAll();
            }
        }
    }

    public synchronized void stop() {
        if (!stopping) {
            stopping = true;
            if (activeConsumer != null) {
                activeConsumer.wakeup();
            }
        }
    }

    public synchronized void awaitClose() {
        while (activeConsumer != null) {
            try {
                wait();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    private void commit(KafkaConsumer<String, T> consumer, ConsumerRecord<String, T> record) {
        var offsets = Map.of(new TopicPartition(record.topic(), record.partition()),
                new OffsetAndMetadata(record.offset() + 1));
        try {
            consumer.commitSync(offsets);
        } catch (WakeupException e) {
            if (!stopping) {
                throw e;
            }
            consumer.commitSync(offsets);
        }
    }
}