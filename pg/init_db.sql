-- =======================================
-- Create database
-- =======================================
CREATE DATABASE source_db;
CREATE DATABASE warehouse_db;


-- =======================================
-- Initialize source db
-- =======================================
\connect source_db
-- Create Debezium User
CREATE ROLE dbz WITH LOGIN REPLICATION PASSWORD 'dbz';

-- # Grant read permission on public
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
GRANT USAGE ON SCHEMA public TO dbz;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO dbz;
ALTER DEFAULT PRIVILEGES FOR ROLE postgres GRANT USAGE ON SCHEMAS TO dbz;
ALTER DEFAULT PRIVILEGES FOR ROLE postgres GRANT SELECT ON TABLES TO dbz;

-- # Create and grant read permission on replication slot
CREATE PUBLICATION all_tables FOR ALL TABLES;
SELECT pg_create_logical_replication_slot('dbz', 'pgoutput');


CREATE TABLE IF NOT EXISTS position (
    account_number TEXT NOT NULL,
    position_id BIGINT GENERATED ALWAYS AS IDENTITY,
    symbol TEXT NOT NULL,
    side TEXT NOT NULL CHECK (side IN ('LONG', 'SHORT')),
    init_volume BIGINT NOT NULL CHECK (init_volume > 0),
    volume BIGINT NOT NULL CHECK (volume >= 0),
    open_price NUMERIC(10, 2) NOT NULL CHECK (open_price > 0),
    open_time TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP,
    close_time TIMESTAMP(6),
    PRIMARY KEY (position_id)
);

-- # Create trade tables
CREATE TABLE IF NOT EXISTS orders (
    account_number TEXT NOT NULL,
    order_id BIGINT GENERATED ALWAYS AS IDENTITY,
    position_id BIGINT DEFAULT NULL,
    symbol TEXT NOT NULL,
    side TEXT NOT NULL CHECK (side IN ('BUY', 'SELL')),
    volume INTEGER NOT NULL CHECK (volume > 0),
    request_price NUMERIC(10, 2) NOT NULL CHECK (request_price > 0),
    request_time TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (order_id),
    FOREIGN KEY (position_id) REFERENCES position (position_id)
);


CREATE TABLE IF NOT EXISTS deal (
    account_number TEXT NOT NULL,
    deal_id BIGINT GENERATED ALWAYS AS IDENTITY,
    order_id BIGINT NOT NULL,
    position_id BIGINT NOT NULL,
    execute_time TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP,
    profit NUMERIC(10, 2),
    PRIMARY KEY (deal_id),
    FOREIGN KEY (order_id) REFERENCES orders (order_id),
    FOREIGN KEY (position_id) REFERENCES position (position_id)
);

-- # Create Ticker table
CREATE TABLE IF NOT EXISTS tick_price (
    symbol TEXT NOT NULL,
    tick_time TIMESTAMP NOT NULL,
    bid NUMERIC(18, 8) NOT NULL,
    ask NUMERIC(18, 8) NOT NULL,
    PRIMARY KEY (symbol, tick_time),
    CHECK (ask >= bid)
);


ALTER TABLE position REPLICA IDENTITY FULL;
ALTER TABLE orders REPLICA IDENTITY FULL;
ALTER TABLE deal REPLICA IDENTITY FULL;

CREATE INDEX IF NOT EXISTS position_open_time_idx ON position (account_number, open_time, position_id);
CREATE INDEX IF NOT EXISTS orders_request_time_idx ON orders (account_number, request_time, position_id);
CREATE INDEX IF NOT EXISTS deal_executed_time_idx ON deal (account_number, execute_time, position_id);
CREATE INDEX IF NOT EXISTS tick_price_idx ON tick_price (symbol, tick_time);


-- =======================================
-- Initialize warehouse db
-- =======================================
\connect warehouse_db
-- # Create Flink user
CREATE ROLE flink WITH LOGIN PASSWORD 'flink';

-- # Grant write permission on public
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
GRANT USAGE, CREATE ON SCHEMA public TO flink;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO flink;
GRANT USAGE ON ALL SEQUENCES IN SCHEMA public TO flink;
ALTER DEFAULT PRIVILEGES FOR ROLE postgres IN SCHEMA public
GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO flink;
ALTER DEFAULT PRIVILEGES FOR ROLE postgres IN SCHEMA public
GRANT USAGE ON SEQUENCES TO flink;


-- # Create trade tables
CREATE TABLE fct_trade(
  position_id BIGINT NOT NULL,
  order_id BIGINT NOT NULL,
  deal_id BIGINT NOT NULL,
  symbol TEXT NOT NULL,
  position_side TEXT NOT NULL,
  init_volume BIGINT NOT NULL,
  open_price NUMERIC(10, 2) NOT NULL,
  open_time TIMESTAMP NOT NULL,
  order_type TEXT NOT NULL,
  request_price NUMERIC(10, 2) NOT NULL,
  execute_time TIMESTAMP NOT NULL,
  profit NUMERIC(10, 2),
  flink_write_time TIMESTAMP NOT NULL,
  PRIMARY KEY (deal_id)
);


-- # Create tick table
CREATE TABLE mart_tick_price (
  symbol TEXT NOT NULL,
  interval_seconds INTEGER NOT NULL,
  window_start TIMESTAMP(3) NOT NULL,
  window_end TIMESTAMP(3) NOT NULL,
  bid_open NUMERIC(18, 8) NOT NULL,
  bid_close NUMERIC(18, 8) NOT NULL,
  bid_high NUMERIC(18, 8) NOT NULL,
  bid_low NUMERIC(18, 8) NOT NULL,
  ask_open NUMERIC(18, 8) NOT NULL,
  ask_close NUMERIC(18, 8) NOT NULL,
  ask_high NUMERIC(18, 8) NOT NULL,
  ask_low NUMERIC(18, 8) NOT NULL,
  spread_avg NUMERIC(18, 8),
  spread_min NUMERIC(18, 8),
  spread_max NUMERIC(18, 8),
  tick_count BIGINT NOT NULL,
  PRIMARY KEY (
        symbol,
        interval_seconds,
        window_start
    )
);


CREATE INDEX IF NOT EXISTS fct_trade_idx ON fct_trade (execute_time, position_id);
CREATE INDEX IF NOT EXISTS mart_tick_price_idx ON mart_tick_price (symbol, interval_seconds, window_start, window_end);
