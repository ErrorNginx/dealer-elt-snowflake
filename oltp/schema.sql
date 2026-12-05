-- Workshop (bengkel) operational database: the *source* system for service data.
-- Applied idempotently by generator/oltp_sim.py (owner: OLTP_DB_USER).
-- Every table has updated_at -> incremental extraction with dlt.

CREATE SCHEMA IF NOT EXISTS workshop;

CREATE TABLE IF NOT EXISTS workshop.customers (
    customer_id  BIGINT PRIMARY KEY,
    full_name    TEXT        NOT NULL,
    phone        TEXT,
    email        TEXT,
    city         TEXT,
    created_at   TIMESTAMPTZ NOT NULL,
    updated_at   TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS workshop.vehicles (
    vehicle_id   BIGINT PRIMARY KEY,
    vin          CHAR(17)    NOT NULL UNIQUE,
    customer_id  BIGINT      NOT NULL REFERENCES workshop.customers (customer_id),
    make         TEXT        NOT NULL,
    model        TEXT        NOT NULL,
    model_year   INT,
    plate_no     TEXT,
    created_at   TIMESTAMPTZ NOT NULL,
    updated_at   TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS workshop.service_work_orders (
    work_order_id BIGSERIAL PRIMARY KEY,
    wo_number     TEXT        NOT NULL UNIQUE,
    dealer_code   TEXT        NOT NULL,
    vehicle_id    BIGINT      NOT NULL REFERENCES workshop.vehicles (vehicle_id),
    customer_id   BIGINT      NOT NULL REFERENCES workshop.customers (customer_id),
    status        TEXT        NOT NULL CHECK (status IN ('OPEN', 'IN_PROGRESS', 'DONE', 'CANCELLED')),
    mileage_km    INT,
    opened_at     TIMESTAMPTZ NOT NULL,
    closed_at     TIMESTAMPTZ,
    created_at    TIMESTAMPTZ NOT NULL,
    updated_at    TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS workshop.service_lines (
    line_id        BIGSERIAL PRIMARY KEY,
    work_order_id  BIGINT      NOT NULL REFERENCES workshop.service_work_orders (work_order_id),
    line_type      TEXT        NOT NULL CHECK (line_type IN ('LABOR', 'PART')),
    part_no        TEXT,
    description    TEXT        NOT NULL,
    qty            NUMERIC(10, 2) NOT NULL,
    unit_price_idr NUMERIC(14, 2) NOT NULL,
    created_at     TIMESTAMPTZ NOT NULL,
    updated_at     TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS ix_customers_updated_at ON workshop.customers (updated_at);
CREATE INDEX IF NOT EXISTS ix_vehicles_updated_at  ON workshop.vehicles (updated_at);
CREATE INDEX IF NOT EXISTS ix_wo_updated_at        ON workshop.service_work_orders (updated_at);
CREATE INDEX IF NOT EXISTS ix_lines_updated_at     ON workshop.service_lines (updated_at);

-- Which business days have been simulated (makes the simulation idempotent).
CREATE TABLE IF NOT EXISTS workshop.sim_runs (
    business_date DATE PRIMARY KEY,
    simulated_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    summary       JSONB
);
