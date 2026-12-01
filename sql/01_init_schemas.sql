-- Crear esquemas de capas de datos en etl_warehouse
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS clean;
CREATE SCHEMA IF NOT EXISTS analytics;



-- Definir tablas en raw
CREATE TABLE IF NOT EXISTS raw.tag_events (
    id BIGSERIAL PRIMARY KEY,
    tag_id BIGINT,
    post_id BIGINT,
    product_id BIGINT,
    user_id BIGINT,
    date_tag TEXT,
    color TEXT,
    click_count INTEGER,
    country TEXT,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS raw.tag_errors (
    id BIGSERIAL PRIMARY KEY,
    raw_payload TEXT,
    error_reason TEXT NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);



-- Definir tablas en clean
CREATE TABLE IF NOT EXISTS clean.tag_events (
    id BIGSERIAL PRIMARY KEY,
    tag_id BIGINT NOT NULL,
    post_id BIGINT NOT NULL,
    product_id BIGINT NOT NULL,
    user_id BIGINT NOT NULL,
    date_tag DATE NOT NULL,
    color VARCHAR(30) NOT NULL,
    click_count INTEGER NOT NULL CHECK (click_count > 0),
    country VARCHAR(50) NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_clean_tag_events_tag_id
    ON clean.tag_events (tag_id);

CREATE TABLE IF NOT EXISTS clean.tag_errors (
    id BIGSERIAL PRIMARY KEY,
    raw_error_id BIGINT UNIQUE REFERENCES raw.tag_errors(id),
    tag_id BIGINT,
    error_code VARCHAR(50) NOT NULL,
    field_name VARCHAR(50),
    error_detail TEXT,
    raw_ingested_at TIMESTAMPTZ,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);


-- Definir tabla en analytics
CREATE TABLE IF NOT EXISTS analytics.daily_tag_metrics (
    date_tag DATE NOT NULL,
    country VARCHAR(50) NOT NULL,
    color VARCHAR(30) NOT NULL,
    total_events BIGINT NOT NULL,
    total_clicks BIGINT NOT NULL,
    unique_users BIGINT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (date_tag, country, color)
);