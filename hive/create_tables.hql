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

CREATE EXTERNAL TABLE IF NOT EXISTS crypto_daily (
  product_id STRING,
  `date` DATE,
  `time` BIGINT,
  open DOUBLE,
  high DOUBLE,
  low DOUBLE,
  close DOUBLE,
  volume DOUBLE
)
STORED AS PARQUET
LOCATION '/data/processed/crypto_daily';

CREATE EXTERNAL TABLE IF NOT EXISTS market_weekly (
  symbol STRING,
  `date` DATE,
  open DOUBLE,
  high DOUBLE,
  low DOUBLE,
  close DOUBLE,
  volume BIGINT
)
STORED AS PARQUET
LOCATION '/data/processed/market_weekly';

CREATE EXTERNAL TABLE IF NOT EXISTS market_daily (
  symbol STRING,
  `date` DATE,
  open DOUBLE,
  high DOUBLE,
  low DOUBLE,
  close DOUBLE,
  volume BIGINT
)
STORED AS PARQUET
LOCATION '/data/processed/market_daily';

CREATE EXTERNAL TABLE IF NOT EXISTS fed_rate (
  `date` DATE,
  value DOUBLE
)
STORED AS PARQUET
LOCATION '/data/processed/fed_rate';