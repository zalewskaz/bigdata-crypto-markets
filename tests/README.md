# Functional tests

Here are the functional tests of our system, one file for each component. Every test has a goal, the steps we did, the expected result and a confirmation (a screenshot from our run). All commands are run from the main project folder.

| File | Component | Tests |
|---|---|---|
| [01_kafka.md](01_kafka.md) | Kafka | 3 |
| [02_nifi_coinbase_trades.md](02_nifi_coinbase_trades.md) | NiFi, Coinbase to Kafka | 3 |
| [03_hdfs.md](03_hdfs.md) | HDFS | 2 |
| [04_nifi_kafka_to_hdfs.md](04_nifi_kafka_to_hdfs.md) | NiFi, trades from Kafka to HDFS | 3 |
| [05_nifi_alpha_vantage.md](05_nifi_alpha_vantage.md) | NiFi, Alpha Vantage to Kafka and HDFS | 5 |
| [06_nifi_coinbase_prices.md](06_nifi_coinbase_prices.md) | NiFi, Coinbase daily candles | 2 |
| [07_spark_hive_hbase.md](07_spark_hive_hbase.md) | Spark, Hive and HBase | 8 |
