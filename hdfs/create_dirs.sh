#!/bin/sh
set -e

hdfs dfsadmin -safemode wait

hdfs dfs -mkdir -p /data/raw/coinbase_trades
hdfs dfs -mkdir -p /data/raw/coinbase_prices
hdfs dfs -mkdir -p /data/raw/alphavantage
# NiFi writes to HDFS as user "nifi"
hdfs dfs -chown -R nifi /data/raw

hdfs dfs -ls -R /data
