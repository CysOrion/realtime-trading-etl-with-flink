-- ==================================================
-- # Summary
-- This pipeline reads changes to the tick_price table which has new 
-- row per tick. two staging view aggregate tick price using tumbling 
-- window using 5s and 10s as interval, respectively. 
-- Flink insert each row into warehouse_db.public.mart_tick_price.
-- ==================================================

-- ==================================================
-- Pipeline Configuration
-- ==================================================

SET 'pipeline.name' = 'mart_tick_price';
SET 'execution.runtime-mode' = 'streaming';
SET 'parallelism.default' = '1';
SET 'table.dml-sync' = 'false';
SET 'table.exec.source.idle-timeout' = '10 s';


-- ==================================================
-- Source Relations
-- ==================================================
CREATE TEMPORARY TABLE src_tick_price (
  symbol STRING NOT NULL,
  tick_time TIMESTAMP_LTZ(6) NOT NULL,
  bid DECIMAL(18, 8) NOT NULL,
  ask DECIMAL(18, 8) NOT NULL,
  event_time AS CAST(tick_time AS TIMESTAMP(3)),
  -- The separator sorts before fractional seconds when the timestamp has none.
  encoded_quote AS CONCAT(CAST(tick_time AS STRING), '!', CAST(bid AS STRING), '!', CAST(ask AS STRING)),
  PRIMARY KEY (symbol, tick_time) NOT ENFORCED,

  WATERMARK FOR event_time AS event_time - INTERVAL '2' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = 'source_db.public.tick_price',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'flink_read',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'debezium-json',
  'debezium-json.schema-include' = 'true',
  'debezium-json.timestamp-format.standard' = 'ISO-8601'
);


-- ==================================================
-- Sink Relations
-- ==================================================

CREATE TEMPORARY TABLE mart_tick_price (
  symbol STRING NOT NULL,
  interval_seconds INT NOT NULL,
  window_start TIMESTAMP(3) NOT NULL,
  window_end TIMESTAMP(3) NOT NULL,
  bid_open DECIMAL(18, 8) NOT NULL,
  bid_close DECIMAL(18, 8) NOT NULL,
  bid_high DECIMAL(18, 8) NOT NULL,
  bid_low DECIMAL(18, 8) NOT NULL,
  ask_open DECIMAL(18, 8) NOT NULL,
  ask_close DECIMAL(18, 8) NOT NULL,
  ask_high DECIMAL(18, 8) NOT NULL,
  ask_low DECIMAL(18, 8) NOT NULL,
  spread_avg DECIMAL(18, 8),
  spread_min DECIMAL(18, 8),
  spread_max DECIMAL(18, 8),
  tick_count BIGINT NOT NULL,
  PRIMARY KEY (
        symbol,
        interval_seconds,
        window_start
    ) NOT ENFORCED
) WITH (
  'connector' = 'jdbc',
  'url' = 'jdbc:postgresql://pg:5432/warehouse_db',
  'username' = 'flink',
  'password' = 'flink',
  'table-name' = 'mart_tick_price'
);


-- ==================================================
-- Aggregation
-- ==================================================

CREATE TEMPORARY VIEW agg_tick_price_5s AS
SELECT
  symbol AS symbol,
  5 AS interval_seconds,
  window_start AS window_start,
  window_end AS window_end,
  CAST(SPLIT_INDEX(MIN(encoded_quote), '!', 1) AS DECIMAL(18, 8)) AS bid_open,
  CAST(SPLIT_INDEX(MAX(encoded_quote), '!', 1) AS DECIMAL(18, 8)) AS bid_close,
  MAX(bid) AS bid_high,
  MIN(bid) AS bid_low,
  CAST(SPLIT_INDEX(MIN(encoded_quote), '!', 2) AS DECIMAL(18, 8)) AS ask_open,
  CAST(SPLIT_INDEX(MAX(encoded_quote), '!', 2) AS DECIMAL(18, 8)) AS ask_close,
  MAX(ask) AS ask_high,
  MIN(ask) AS ask_low,
  AVG((ask - bid) / ((ask + bid) / 2) * 10000) AS spread_avg,
  MIN((ask - bid) / ((ask + bid) / 2) * 10000) AS spread_min,
  MAX((ask - bid) / ((ask + bid) / 2) * 10000) AS spread_max,
  COUNT(1) AS tick_count
FROM TABLE(
    TUMBLE(
        TABLE src_tick_price,
        DESCRIPTOR(event_time),
        INTERVAL '5' SECONDS
    )
)
GROUP BY
    symbol,
    window_start,
    window_end;

CREATE TEMPORARY VIEW agg_tick_price_10s AS
SELECT
  symbol AS symbol,
  10 AS interval_seconds,
  window_start AS window_start,
  window_end AS window_end,
  CAST(SPLIT_INDEX(MIN(encoded_quote), '!', 1) AS DECIMAL(18, 8)) AS bid_open,
  CAST(SPLIT_INDEX(MAX(encoded_quote), '!', 1) AS DECIMAL(18, 8)) AS bid_close,
  MAX(bid) AS bid_high,
  MIN(bid) AS bid_low,
  CAST(SPLIT_INDEX(MIN(encoded_quote), '!', 2) AS DECIMAL(18, 8)) AS ask_open,
  CAST(SPLIT_INDEX(MAX(encoded_quote), '!', 2) AS DECIMAL(18, 8)) AS ask_close,
  MAX(ask) AS ask_high,
  MIN(ask) AS ask_low,
  AVG((ask - bid) / ((ask + bid) / 2) * 10000) AS spread_avg,
  MIN((ask - bid) / ((ask + bid) / 2) * 10000) AS spread_min,
  MAX((ask - bid) / ((ask + bid) / 2) * 10000) AS spread_max,
  COUNT(1) AS tick_count
FROM TABLE(
    TUMBLE(
        TABLE src_tick_price,
        DESCRIPTOR(event_time),
        INTERVAL '10' SECONDS
    )
)
GROUP BY
    symbol,
    window_start,
    window_end;


-- ==================================================
-- Pipeline Execution
-- ==================================================
INSERT INTO mart_tick_price SELECT * FROM agg_tick_price_5s;

INSERT INTO mart_tick_price SELECT * FROM agg_tick_price_10s;
