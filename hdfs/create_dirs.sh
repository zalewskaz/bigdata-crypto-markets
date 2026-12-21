#!/bin/sh
set -e

hdfs dfsadmin -safemode wait

hdfs dfs -mkdir -p /data/raw/coinbase_trades
hdfs dfs -mkdir -p /data/raw/coinbase_prices
hdfs dfs -mkdir -p /data/raw/alphavantage_market_weekly
hdfs dfs -mkdir -p /data/raw/alphavantage_market_daily
hdfs dfs -mkdir -p /data/raw/alphavantage_fed_rate
hdfs dfs -chown -R nifi /data/raw

hdfs dfs -mkdir -p /data/processed
hdfs dfs -chown spark /data/processed

hdfs dfs -mkdir -p /tmp /user/hive/warehouse
hdfs dfs -chmod 1777 /tmp
hdfs dfs -chown -R hive /user/hive

hdfs dfs -ls -R /data
