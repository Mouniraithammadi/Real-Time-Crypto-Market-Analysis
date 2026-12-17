-- PostgreSQL schema for Machine 2 (Serving: API + Grafana)

CREATE TABLE IF NOT EXISTS silver_ohlcv (
    symbol  TEXT             NOT NULL,
    minute  TIMESTAMPTZ      NOT NULL,
    open    DOUBLE PRECISION NOT NULL,
    high    DOUBLE PRECISION NOT NULL,
    low     DOUBLE PRECISION NOT NULL,
    close   DOUBLE PRECISION NOT NULL,
    volume  DOUBLE PRECISION NOT NULL,
    PRIMARY KEY (symbol, minute)
);

CREATE TABLE IF NOT EXISTS gold_indicators (
    symbol               TEXT             NOT NULL,
    window_end           TIMESTAMPTZ      NOT NULL,
    sma                  DOUBLE PRECISION,
    volatility           DOUBLE PRECISION,
    is_anomaly           BOOLEAN          DEFAULT FALSE,
    cluster              INTEGER,
    distance_to_centroid DOUBLE PRECISION,
    PRIMARY KEY (symbol, window_end)
);

DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'grafana_reader') THEN
        CREATE ROLE grafana_reader WITH LOGIN PASSWORD 'grafana_reader_pass';
    END IF;
END
$$;

GRANT CONNECT ON DATABASE crypto_lake TO grafana_reader;
GRANT USAGE ON SCHEMA public TO grafana_reader;
GRANT SELECT ON silver_ohlcv, gold_indicators TO grafana_reader;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO grafana_reader;
