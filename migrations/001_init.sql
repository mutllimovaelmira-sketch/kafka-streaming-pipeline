CREATE TABLE IF NOT EXISTS window_aggregations (
    window_start TIMESTAMPTZ NOT NULL,
    window_end   TIMESTAMPTZ NOT NULL,
    entity_id    TEXT        NOT NULL,
    event_count  BIGINT      NOT NULL,
    sum_value    DOUBLE PRECISION NOT NULL,
    avg_value    DOUBLE PRECISION NOT NULL,
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (window_start, window_end, entity_id)
);

CREATE TABLE IF NOT EXISTS dead_letter_events (
    id           BIGSERIAL PRIMARY KEY,
    raw_payload  TEXT        NOT NULL,
    reason       TEXT        NOT NULL,
    received_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS late_events (
    id              BIGSERIAL PRIMARY KEY,
    event_id        TEXT        NOT NULL,
    event_timestamp TIMESTAMPTZ NOT NULL,
    entity_id       TEXT        NOT NULL,
    numeric_value   DOUBLE PRECISION NOT NULL,
    window_start    TIMESTAMPTZ NOT NULL,
    window_end      TIMESTAMPTZ NOT NULL,
    watermark_ts    TIMESTAMPTZ NOT NULL,
    received_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
