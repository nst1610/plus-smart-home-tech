package ru.yandex.practicum.analyzer.repository;

import java.util.Collection;
import java.util.Optional;
import org.springframework.data.jpa.repository.JpaRepository;
import ru.yandex.practicum.analyzer.entity.Sensor;

public interface SensorRepository extends JpaRepository<Sensor, String> {
    long countByHubIdAndIdIn(String hubId, Collection<String> ids);

    Optional<Sensor> findByIdAndHubId(String id, String hubId);
}