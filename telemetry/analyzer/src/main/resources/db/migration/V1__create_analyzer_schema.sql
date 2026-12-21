CREATE TABLE IF NOT EXISTS scenarios (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    hub_id VARCHAR NOT NULL,
    name VARCHAR,
    UNIQUE(hub_id, name)
);

CREATE TABLE IF NOT EXISTS sensors (
    id VARCHAR PRIMARY KEY,
    hub_id VARCHAR NOT NULL
);

CREATE TABLE IF NOT EXISTS conditions (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    type VARCHAR,
    operation VARCHAR,
    value INTEGER
);

CREATE TABLE IF NOT EXISTS actions (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    type VARCHAR,
    value INTEGER
);

CREATE TABLE IF NOT EXISTS scenario_conditions (
    scenario_id BIGINT REFERENCES scenarios(id),
    sensor_id VARCHAR REFERENCES sensors(id),
    condition_id BIGINT REFERENCES conditions(id),
    PRIMARY KEY (scenario_id, sensor_id, condition_id)
);

CREATE TABLE IF NOT EXISTS scenario_actions (
    scenario_id BIGINT REFERENCES scenarios(id),
    sensor_id VARCHAR REFERENCES sensors(id),
    action_id BIGINT REFERENCES actions(id),
    PRIMARY KEY (scenario_id, sensor_id, action_id)
);

CREATE OR REPLACE FUNCTION check_hub_id()
RETURNS TRIGGER AS
'
BEGIN
    IF (SELECT hub_id FROM scenarios WHERE id = NEW.scenario_id) != (SELECT hub_id FROM sensors WHERE id = NEW.sensor_id) THEN
        RAISE EXCEPTION ''Hub IDs do not match for scenario_id % and sensor_id %'', NEW.scenario_id, NEW.sensor_id;
    END IF;
    RETURN NEW;
END;
'
LANGUAGE plpgsql;

CREATE OR REPLACE TRIGGER tr_biu_scenario_conditions_hub_id_check
BEFORE INSERT OR UPDATE OF scenario_id, sensor_id ON scenario_conditions
FOR EACH ROW
EXECUTE FUNCTION check_hub_id();

CREATE OR REPLACE TRIGGER tr_biu_scenario_actions_hub_id_check
BEFORE INSERT OR UPDATE OF scenario_id, sensor_id ON scenario_actions
FOR EACH ROW
EXECUTE FUNCTION check_hub_id();

CREATE OR REPLACE FUNCTION prevent_hub_id_change()
RETURNS TRIGGER AS $$
BEGIN
    IF OLD.hub_id IS DISTINCT FROM NEW.hub_id THEN
        RAISE EXCEPTION ''Cannot change hub_id in table %'', TG_TABLE_NAME;
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE TRIGGER tr_au_scenario_hub_id_check
AFTER UPDATE OF hub_id ON scenarios
FOR EACH ROW
EXECUTE FUNCTION prevent_hub_id_change();

CREATE OR REPLACE TRIGGER tr_au_sensor_hub_id_check
AFTER UPDATE OF hub_id ON sensors
FOR EACH ROW
EXECUTE FUNCTION prevent_hub_id_change();
