-- ==================================================
-- # Summary
-- This pipeline reads changes to the orders, deal, and position tables
-- from Kafka. The staging view joins the three streams to produce one row
-- per matched deal. Flink upserts each row into warehouse_db.public.fct_trade
-- using deal_id as the key.
-- ==================================================


-- ==================================================
-- Pipeline Configuration
-- ==================================================

SET 'pipeline.name' = 'fct_trade';
SET 'execution.runtime-mode' = 'streaming';
SET 'parallelism.default' = '1';
SET 'table.dml-sync' = 'false';


-- ==================================================
-- Source Relations
-- ==================================================
CREATE TEMPORARY TABLE src_position (
  account_number STRING NOT NULL,
  position_id BIGINT NOT NULL,
  symbol STRING NOT NULL,
  side STRING NOT NULL,
  init_volume BIGINT NOT NULL,
  volume BIGINT NOT NULL,
  open_price DECIMAL(10, 2) NOT NULL,
  open_time TIMESTAMP_LTZ NOT NULL,
  close_time TIMESTAMP_LTZ(6),
  PRIMARY KEY (position_id) NOT ENFORCED
) WITH (
  'connector' = 'kafka',
  'topic' = 'source_db.public.position',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'flink_read',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'debezium-json',
  'debezium-json.schema-include' = 'true',
  'debezium-json.timestamp-format.standard' = 'ISO-8601'
);


CREATE TEMPORARY TABLE src_orders (
  account_number STRING NOT NULL,
  order_id BIGINT NOT NULL,
  position_id BIGINT,
  symbol STRING NOT NULL,
  side STRING NOT NULL,
  volume INT NOT NULL,
  request_price DECIMAL(10, 2) NOT NULL,
  request_time TIMESTAMP_LTZ(6) NOT NULL,
  PRIMARY KEY (order_id) NOT ENFORCED
) WITH (
  'connector' = 'kafka',
  'topic' = 'source_db.public.orders',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'flink_read',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'debezium-json',
  'debezium-json.schema-include' = 'true',
  'debezium-json.timestamp-format.standard' = 'ISO-8601'
);


CREATE TEMPORARY TABLE src_deal (
  account_number STRING NOT NULL,
  deal_id BIGINT NOT NULL,
  order_id BIGINT NOT NULL,
  position_id BIGINT NOT NULL,
  execute_time TIMESTAMP_LTZ(6) NOT NULL,
  profit DECIMAL(10, 2),
  PRIMARY KEY (deal_id) NOT ENFORCED
) WITH (
  'connector' = 'kafka',
  'topic' = 'source_db.public.deal',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'flink_read',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'debezium-json',
  'debezium-json.schema-include' = 'true',
  'debezium-json.timestamp-format.standard' = 'ISO-8601'
);


-- ==================================================
-- Transformation
-- ==================================================
CREATE VIEW stg_trade AS 
SELECT
  p.position_id AS position_id,
  o.order_id AS order_id,
  d.deal_id AS deal_id,
  p.symbol AS symbol,
  p.side AS position_side,
  p.init_volume AS init_volume,
  p.open_price AS open_price,
  CAST(p.open_time AS TIMESTAMP) AS open_time,
  o.side AS order_type,
  o.request_price AS request_price,
  CAST(d.execute_time AS TIMESTAMP) AS execute_time,
  d.profit AS profit,
  CURRENT_TIMESTAMP AS flink_write_time
FROM src_deal d
JOIN src_orders o ON d.order_id = o.order_id
JOIN src_position p ON o.position_id = p.position_id;



-- ==================================================
-- Sink Relations
-- ==================================================
CREATE TEMPORARY TABLE IF NOT EXISTS fct_trade(
  position_id BIGINT NOT NULL,
  order_id BIGINT NOT NULL,
  deal_id BIGINT NOT NULL,
  symbol STRING NOT NULL,
  position_side STRING NOT NULL,
  init_volume BIGINT NOT NULL,
  open_price DECIMAL(10, 2) NOT NULL,
  open_time TIMESTAMP NOT NULL,
  order_type STRING NOT NULL,
  request_price DECIMAL(10, 2) NOT NULL,
  execute_time TIMESTAMP NOT NULL,
  profit DECIMAL(10, 2),
  flink_write_time TIMESTAMP NOT NULL,
  PRIMARY KEY (deal_id) NOT ENFORCED
) WITH (
  'connector' = 'jdbc',
  'url' = 'jdbc:postgresql://pg:5432/warehouse_db',
  'username' = 'flink',
  'password' = 'flink',
  'table-name' = 'fct_trade'
);


-- ==================================================
-- Pipeline Execution
-- ==================================================
INSERT INTO fct_trade SELECT * FROM stg_trade;

