CREATE TABLE IF NOT EXISTS telemetry_poc (
    id BIGSERIAL PRIMARY KEY,
    device_id VARCHAR(128) NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL,
    payload JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (device_id, recorded_at)
);

CREATE INDEX IF NOT EXISTS idx_telemetry_poc_payload_gin
    ON telemetry_poc USING GIN (payload);