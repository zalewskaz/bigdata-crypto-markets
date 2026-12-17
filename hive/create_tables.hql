CREATE DATABASE IF NOT EXISTS crypto;
USE crypto;

CREATE EXTERNAL TABLE IF NOT EXISTS trades (
  trade_id BIGINT,
  price DOUBLE,
  size DOUBLE,
  side STRING,
  sequence BIGINT,
  `time` TIMESTAMP
)
PARTITIONED BY (day DATE, product_id STRING)
STORED AS PARQUET
LOCATION '/data/processed/trades';

MSCK REPAIR TABLE trades;
