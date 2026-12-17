# Tests: HDFS

## HDFS is running

**Goal:** We want to check if the namenode is running and if the datanode is connected to it, because without a datanode HDFS cannot store any files.

**Steps:** We run the `hdfs dfsadmin -report` command, which shows the state of HDFS. We also open the HDFS web UI at <http://localhost:9870>, where the **Summary** section shows the number of live datanodes.
```bash
docker compose exec namenode hdfs dfsadmin -report | head -20
```

**Expected result:** The report should show the available disk space and no missing or corrupt blocks. The web UI should show one live datanode.

**Confirmation**:

![HDFS report](img/hdfs_report.png)

The report shows 452 GB of configured capacity, about 72 MB used by our data, and 0 missing or corrupt blocks.

![HDFS web UI](img/hdfs_web_ui.png)

In the web UI we can see `Live Nodes: 1` and `Dead Nodes: 0`, so the datanode is connected and HDFS is working.

## Raw zone directories are created

**Goal:** When the system starts, the hdfs service runs our script `hdfs/create_dirs.sh`. It should create the directories for the raw data of every source and give them to the `nifi` user, because NiFi writes to HDFS as this user. We want to check that this worked.

**Steps:** We list the `/data/raw` directory.
```bash
docker compose exec namenode hdfs dfs -ls /data/raw
```

**Expected result:** There should be three directories: `alphavantage`, `coinbase_prices` and `coinbase_trades`, and their owner should be `nifi`.

**Confirmation**:

![HDFS directories](img/hdfs_directories.png)

All three directories exist and belong to `nifi`.
