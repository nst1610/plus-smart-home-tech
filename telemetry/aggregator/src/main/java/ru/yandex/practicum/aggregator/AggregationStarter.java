package ru.yandex.practicum.aggregator;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.avro.specific.SpecificRecordBase;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.aggregator.config.KafkaTopics;
import ru.yandex.practicum.aggregator.service.SnapshotService;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;

@Slf4j
@Component
@RequiredArgsConstructor
public class AggregationStarter {
    private static final Duration POLL_TIMEOUT = Duration.ofSeconds(1);

    private final Consumer<String, SensorEventAvro> consumer;
    private final Producer<String, SpecificRecordBase> producer;
    private final SnapshotService snapshotService;
    private final KafkaTopics topics;
    private volatile boolean running = true;

    public void start() {
        Thread aggregationThread = Thread.currentThread();
        Thread shutdownHook = new Thread(() -> {
            stop();
            try {
                aggregationThread.join();
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
            }
        }, "aggregator-shutdown");
        Map<TopicPartition, OffsetAndMetadata> currentOffsets = new HashMap<>();
        try {
            Runtime.getRuntime().addShutdownHook(shutdownHook);
            if (!running) {
                return;
            }
            consumer.subscribe(List.of(topics.sensors()));
            while (running) {
                for (ConsumerRecord<String, SensorEventAvro> record : consumer.poll(POLL_TIMEOUT)) {
                    if (!running) {
                        break;
                    }
                    handleRecord(record);
                    currentOffsets.put(new TopicPartition(record.topic(), record.partition()),
                            new OffsetAndMetadata(record.offset() + 1));
                }
                if (!currentOffsets.isEmpty()) {
                    consumer.commitSync(Map.copyOf(currentOffsets));
                    currentOffsets.clear();
                }
            }
        } catch (WakeupException ignored) {
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
        } catch (Exception exception) {
            log.error("Ошибка во время обработки событий от датчиков", exception);
            throw new IllegalStateException("Не удалось продолжить агрегацию событий", exception);
        } finally {
            boolean interrupted = Thread.interrupted();
            try {
                closeClients(currentOffsets);
            } finally {
                running = false;
                try {
                    Runtime.getRuntime().removeShutdownHook(shutdownHook);
                } catch (IllegalStateException ignored) {
                }
                if (interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
        }
    }

    private void handleRecord(ConsumerRecord<String, SensorEventAvro> record)
        throws ExecutionException, InterruptedException {
        if (record.value() == null) {
            return;
        }
        Optional<SensorsSnapshotAvro> updatedSnapshot = snapshotService.updateState(record.value());
        if (updatedSnapshot.isPresent()) {
            SensorsSnapshotAvro snapshot = updatedSnapshot.get();
            ProducerRecord<String, SpecificRecordBase> outgoing = new ProducerRecord<>(
                    topics.snapshots(), null, snapshot.getTimestamp().toEpochMilli(), snapshot.getHubId(), snapshot);
            producer.send(outgoing).get();
        }
    }

    private void closeClients(Map<TopicPartition, OffsetAndMetadata> currentOffsets) {
        try {
            producer.flush();
            if (!currentOffsets.isEmpty()) {
                try {
                    consumer.commitSync(currentOffsets);
                } catch (WakeupException ignored) {
                    consumer.commitSync(currentOffsets);
                }
            }
        } finally {
            try {
                log.info("Закрываем консьюмер");
                consumer.close();
            } finally {
                log.info("Закрываем продюсер");
                producer.close();
            }
        }
    }

    public void stop() {
        running = false;
        consumer.wakeup();
    }
}