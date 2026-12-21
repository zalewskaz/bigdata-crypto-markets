# Spark, Hive and HBase tests

## Spark cleans the trades

Goal: `spark/trades_to_parquet.py` reads the raw trades (Avro) from HDFS, removes empty and wrong records and duplicates, and saves the rest as Parquet. We check how many records were removed and why.

Steps:
```bash
docker compose exec spark /opt/spark/bin/spark-submit --master "local[2]" \
  --packages org.apache.spark:spark-avro_2.12:3.5.6 \
  /opt/spark-apps/trades_to_parquet.py 2>/dev/null | grep records
```

Expected result: the number of raw, clean and removed records. Removed records should be only duplicates, because Coinbase sends correct trades.

Confirmation:

![Spark trades](img/spark_trades.png)

Spark read 2 739 427 trades and kept 2 730 681. The 8746 removed ones are all duplicates: in the raw data there are exactly 2 730 681 different pairs of `product_id` and `trade_id`, and there were no empty fields, prices or sizes below zero or other values of `side`. The duplicates come from the times when NiFi read the same trades from Kafka again after a restart.

## Spark cleans the candles and the market data

Goal: `spark/batch_to_parquet.py` does the same for the Coinbase candles and the Alpha Vantage data. It also keeps only the data from 2017 and removes days that were downloaded more than once.

Steps:
```bash
docker compose exec spark /opt/spark/bin/spark-submit --master "local[2]" \
  --packages org.apache.spark:spark-avro_2.12:3.5.6 \
  /opt/spark-apps/batch_to_parquet.py 2>/dev/null | grep raw
```

Expected result: one line for each dataset. Nothing removed from the candles, because they are downloaded from 2017. From the market data the years before 2017 and the repeated days are removed.

Confirmation:

![Spark batch](img/spark_batch.png)

All 7282 candles stayed. In `market_weekly` 1560 records are left, which is 3 symbols × 520 weeks from 2017, the rest is older history. `market_daily` and `fed_rate` were downloaded on two days, so half of the raw records are repeated days. After removing them and the years before 2017 there are 303 daily prices (101 days × 3 symbols) and 3638 days of the Fed rate.

## Parquet files are in HDFS

Goal: check that the cleaned data is saved in the processed zone in HDFS.

Steps:
```bash
docker compose exec namenode hdfs dfs -du -h /data/processed
```

Expected result: five directories, one for each dataset.

Confirmation:

![HDFS processed](img/hdfs_processed.png)

All five datasets are there. The trades take 80 MB, the other datasets less than 1 MB each.

## Hive sees the same data

Goal: the Hive tables are external tables on the Parquet files, so Hive should see exactly as many rows as Spark saved.

Steps: first we refresh the tables (`MSCK REPAIR TABLE` adds the new days of trades), then we count the rows in all five tables.
```bash
docker compose exec hive beeline -u jdbc:hive2://localhost:10000 -f /opt/hive-scripts/create_tables.hql 2>/dev/null
docker compose exec hive beeline -u jdbc:hive2://localhost:10000 --silent=true -e "SELECT 'trades', COUNT(*) FROM crypto.trades UNION ALL SELECT 'crypto_daily', COUNT(*) FROM crypto.crypto_daily UNION ALL SELECT 'market_weekly', COUNT(*) FROM crypto.market_weekly UNION ALL SELECT 'market_daily', COUNT(*) FROM crypto.market_daily UNION ALL SELECT 'fed_rate', COUNT(*) FROM crypto.fed_rate;" 2>/dev/null
```

Expected result: the same numbers as the clean records from Spark.

Confirmation:

![Hive counts](img/hive_counts.png)

All numbers are the same as in Spark: 2 730 681 trades, 7282 candles, 1560 weekly and 303 daily prices and 3638 days of the Fed rate.

## The trades table is partitioned by day and pair

Goal: the `trades` table is partitioned by `day` and `product_id`, so a query about one day or one pair reads only the files it needs. We check that Hive knows all partitions written by Spark.

Steps:
```bash
docker compose exec hive beeline -u jdbc:hive2://localhost:10000 --silent=true \
  -e "SHOW PARTITIONS crypto.trades;" 2>/dev/null | grep '|'
```

Expected result: one partition for every day we collected trades and every pair.

Confirmation:

![Hive partitions](img/hive_partitions.png)

There are 12 partitions, 6 days (16 to 21 December) × 2 pairs, the same as the directories made by Spark in `/data/processed/trades`.

## Results are saved in HBase

Goal: `spark/build_views.py` reads the Parquet files, computes the daily view, the rolling correlations and the hourly trade statistics and saves them in three HBase tables. We check that the rows are in HBase and that one day has all the data.

Steps:
```bash
docker compose exec spark /opt/spark/bin/spark-submit --master "local[2]" \
  /opt/spark-apps/build_views.py 2>/dev/null | grep hbase
docker compose exec hbase hbase shell
```
and in the HBase shell:
```
count 'daily_view'
get 'daily_view', '20261218'
```

Expected result: one row in `daily_view` for every day from 1 January 2017. The row of one day has candles of BTC and ETH, prices of the ETFs, the Fed rate and a summary of our trades.

Confirmation:

![Spark to HBase](img/spark_hbase.png)

![HBase count](img/hbase_count.png)

![HBase get](img/hbase_get.png)

Spark saved 3642 days in `daily_view`, 9756 rows in `correlations` and 108 hours in `hourly_stats`. There are only 108 hours, because we collect trades only for a few days and the laptop was sometimes asleep. `count` in HBase also shows 3642 rows. The row for 18 December has all four column families: `crypto` (BTC closed at 45 696.65 USD), `market` (SPY 727.39), `macro` (Fed rate 4.14) and `trades` (731 726 BTC trades that day).

## HBase table has the planned column families

Goal: `daily_view` should have the four column families from our plan, one for each kind of data: `crypto`, `market`, `macro` and `trades`.

Steps: in the HBase shell:
```
describe 'daily_view'
```

Expected result: the table is enabled and has four column families.

Confirmation:

![HBase describe](img/hbase_describe.png)

The table is enabled and has exactly the four column families `crypto`, `macro`, `market` and `trades`, each keeping one version of a value.

## Results in HBase are correct

Goal: the statistics in HBase are computed by Spark, so we check them with a different tool. We count the trades in Hive with SQL and compare the numbers with the trade counts that Spark saved in HBase, for every day and pair and for every hour of one day.

Steps: in Hive we count the trades for every day and pair, and for every hour of 21 December (BTC-USD):
```bash
docker compose exec hive beeline -u jdbc:hive2://localhost:10000 --silent=true \
  -e "SELECT day, product_id, COUNT(*) FROM crypto.trades GROUP BY day, product_id ORDER BY day, product_id;" 2>/dev/null | grep '|'
docker compose exec hive beeline -u jdbc:hive2://localhost:10000 --silent=true \
  -e "SELECT hour(\`time\`), COUNT(*) FROM crypto.trades WHERE product_id='BTC-USD' AND day='2026-12-21' GROUP BY hour(\`time\`) ORDER BY 1;" 2>/dev/null | grep '|'
```
Then in the HBase shell we read the same numbers from `daily_view` and `hourly_stats`:
```
scan 'daily_view', {COLUMNS => ['trades:btc_trade_count', 'trades:eth_trade_count'], STARTROW => '20261216'}
scan 'hourly_stats', {COLUMNS => 'stats:trade_count', ROWPREFIXFILTER => 'BTC-USD#20261221'}
```

Expected result: the same numbers in Hive and HBase.

Confirmation:

![Hive trades per day](img/hive_trades_per_day.png)

![HBase trades per day](img/hbase_trades_per_day.png)

![Hive trades per hour](img/hive_trades_per_hour.png)

![HBase trades per hour](img/hbase_trades_per_hour.png)

All 12 days and pairs have the same number of trades in Hive and in HBase, for example 824 754 BTC trades on 17 December. The 13 hours of 21 December are also the same, for example 128 081 BTC trades between 14:00 and 15:00. There are no rows for 0:00 to 7:00 and 18:00 to 20:00, because the laptop was asleep then and no trades were collected.
