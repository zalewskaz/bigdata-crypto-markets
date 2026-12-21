# HDFS tests

## HDFS is running

Goal: check if the namenode works and the datanode is connected to it. Without a datanode HDFS can't store anything.

Steps: we run `hdfs dfsadmin -report` and also look at the web UI at <http://localhost:9870> (Summary section).
```bash
docker compose exec namenode hdfs dfsadmin -report | head -20
```

Expected result: the report shows free space and no missing or corrupt blocks, the web UI shows one live datanode.

Confirmation:

![HDFS report](img/hdfs_report.png)

452 GB of capacity, about 72 MB used by our data, 0 missing and 0 corrupt blocks.

![HDFS web UI](img/hdfs_web_ui.png)

`Live Nodes: 1` and `Dead Nodes: 0`, so the datanode is connected.

## Directories are created

Goal: at start the `hdfs-init` service runs our script `hdfs/create_dirs.sh`. It should create a directory for the raw data of each source and give it to the `nifi` user, because NiFi writes to HDFS as this user. It also creates `/data/processed` for Spark and `/user/hive` for Hive, each with its own owner.

Steps:
```bash
docker compose exec namenode hdfs dfs -ls /data/raw /data/processed /user/hive
```

Expected result: in `/data/raw` five directories owned by `nifi`: `alphavantage_fed_rate`, `alphavantage_market_daily`, `alphavantage_market_weekly`, `coinbase_prices` and `coinbase_trades`. Directories in `/data/processed` belong to `spark` and `/user/hive/warehouse` belongs to `hive`.

Confirmation:

![HDFS directories](img/hdfs_directories.png)

All five raw directories are there and belong to `nifi`. In `/data/processed` Spark already made one directory for each cleaned dataset, all owned by `spark`. In `/user/hive` there is `warehouse` and `hive`, which Hive made for itself at the first start. Both belong to `hive`.
