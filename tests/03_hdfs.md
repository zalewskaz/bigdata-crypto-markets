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

## Raw zone directories are created

Goal: at start the `hdfs-init` service runs our script `hdfs/create_dirs.sh`. It should create a directory for the raw data of each source and give it to the `nifi` user, because NiFi writes to HDFS as this user.

Steps:
```bash
docker compose exec namenode hdfs dfs -ls /data/raw
```

Expected result: three directories, `alphavantage`, `coinbase_prices` and `coinbase_trades`, owned by `nifi`.

Confirmation:

![HDFS directories](img/hdfs_directories.png)

All three are there and belong to `nifi`.
