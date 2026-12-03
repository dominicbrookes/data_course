-- Runs once, the first time the database container starts with an empty volume.
-- The raw table keeps every column as text: data exactly as it arrived.
CREATE TABLE raw_orders (
    order_id     TEXT,
    order_date   TEXT,
    customer_id  TEXT,
    city         TEXT,
    category     TEXT,
    status       TEXT,
    amount_gbp   TEXT
);

COPY raw_orders FROM '/docker-entrypoint-initdb.d/orders_raw.csv' WITH (FORMAT csv, HEADER true);
