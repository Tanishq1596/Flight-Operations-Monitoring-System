CREATE TABLE IF NOT EXISTS current_aircraft_state (
    icao24 TEXT PRIMARY KEY,
    callsign TEXT,
    latitude DOUBLE PRECISION,
    longitude DOUBLE PRECISION,
    altitude_m DOUBLE PRECISION,
    velocity_mps DOUBLE PRECISION,
    movement_status TEXT,
    region_id TEXT,
    last_event_time TIMESTAMPTZ,
    last_observed_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ DEFAULT now()
);

CREATE TABLE IF NOT EXISTS aircraft_alerts (
    alert_id TEXT PRIMARY KEY,
    icao24 TEXT,
    alert_type TEXT NOT NULL,
    alert_time TIMESTAMPTZ NOT NULL,
    severity TEXT NOT NULL,
    details TEXT
);

CREATE TABLE IF NOT EXISTS regional_airspace_metrics (
    window_start TIMESTAMPTZ NOT NULL,
    window_end TIMESTAMPTZ NOT NULL,
    region_id TEXT NOT NULL,
    aircraft_count BIGINT,
    average_velocity_mps DOUBLE PRECISION,
    average_altitude_m DOUBLE PRECISION,
    maximum_altitude_m DOUBLE PRECISION,
    CONSTRAINT regional_airspace_metrics_window_region_key
        UNIQUE (window_start, window_end, region_id)
);

CREATE TABLE IF NOT EXISTS aircraft_transitions (
    transition_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    icao24 TEXT NOT NULL,
    transition_type TEXT NOT NULL,
    previous_on_ground BOOLEAN NOT NULL,
    current_on_ground BOOLEAN NOT NULL,
    transition_time TIMESTAMPTZ NOT NULL,
    observed_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS daily_airspace_summary (
    summary_date DATE PRIMARY KEY,
    total_observations BIGINT NOT NULL DEFAULT 0,
    distinct_aircraft BIGINT NOT NULL DEFAULT 0,
    average_velocity_mps DOUBLE PRECISION,
    average_altitude_m DOUBLE PRECISION,
    generated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_current_aircraft_region ON current_aircraft_state(region_id);
CREATE INDEX IF NOT EXISTS idx_alerts_time ON aircraft_alerts(alert_time DESC);
CREATE INDEX IF NOT EXISTS idx_metrics_window ON regional_airspace_metrics(window_start DESC);
CREATE INDEX IF NOT EXISTS idx_transitions_time ON aircraft_transitions(transition_time DESC);
