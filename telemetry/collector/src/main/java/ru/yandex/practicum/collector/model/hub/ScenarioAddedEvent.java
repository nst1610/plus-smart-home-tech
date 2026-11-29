package ru.yandex.practicum.collector.model.hub;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.Size;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotNull;
import java.util.List;
import lombok.Getter;
import lombok.Setter;

@Getter
@Setter
public class ScenarioAddedEvent extends HubEvent {
    @NotBlank @Size(min = 3)
    private String name;
    @NotEmpty
    private List<@NotNull @Valid ScenarioCondition> conditions;
    @NotEmpty
    private List<@NotNull @Valid DeviceAction> actions;

    @Override
    public HubEventType getType() {
        return HubEventType.SCENARIO_ADDED;
    }
}