# NiFi tests: trades from Kafka to HDFS

## Avro files are written to HDFS

Goal: check if trades from Kafka are saved in HDFS as Avro files, about one file every 15 minutes, with a separate directory for each day.

Steps: list the day directories and then the files of one day.
```bash
docker compose exec namenode hdfs dfs -ls /data/raw/coinbase_trades
docker compose exec namenode hdfs dfs -ls /data/raw/coinbase_trades/2026-12-19
```

Expected result: a directory for every day the system was running, with files `trades_<yyyyMMdd_HHmmss>.avro` every 15 minutes or so.

Confirmation:

![HDFS day directories](img/hdfs_trades_days.png)

![HDFS trade files](img/hdfs_trades_files.png)

There are directories for 16 to 19 December. On the 19th the files come every 15 minutes (22:00, 22:15, 22:30). The bigger file from 17:59 has the trades NiFi read again from Kafka after a restart. Between 18:47 and 21:45 there is nothing, because the laptop restarted and Coinbase had a maintenance break at that time.

## Files have the correct Avro schema

Goal: an Avro file has its schema at the beginning. We check that the files are really Avro and use the schema we set in the `JsonTreeReader` service.

Steps: `hdfs dfs -head` prints the first kilobyte of a file, and `strings` leaves only the readable text.
```bash
docker compose exec namenode hdfs dfs -head /data/raw/coinbase_trades/2026-12-16/trades_20261216_161829.avro | strings | head -3
```

Expected result: the `avro.schema` header and our `Trade` record with the seven fields.

Confirmation:

![Avro schema](img/avro_schema.png)

The file starts with the Avro header and our schema.

## Kafka keeps the trades when writing to HDFS stops

Goal: this is the main reason we have Kafka in the middle. If the part that writes to HDFS stops (for example HDFS is down), no trades should be lost. They should wait in Kafka and be written later. We stop `kafka_to_hdfs` for a moment and watch the consumer lag, so the number of messages NiFi hasn't read yet.

Steps:
1. Check the lag of the `nifi-hdfs` group:
   ```bash
   docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group nifi-hdfs
   ```
2. In NiFi, right-click the `kafka_to_hdfs` group, Stop, wait 2 minutes.
3. Check the lag again.
4. Start the group again, wait 30 seconds and check the lag one more time.

Expected result: the lag is around 0 at first, grows while the group is stopped (the Coinbase flow is still sending trades) and goes back to around 0 after the start.

Confirmation:

Before stopping:

![lag before stop](img/buffer_before.png)

After 2 minutes stopped:

![lag while stopped](img/buffer_stopped.png)

30 seconds after starting again:

![lag after start](img/buffer_after.png)

At first the lag was 0. With the group stopped there were no active consumers and 1165 trades waited in Kafka (990 + 175). Half a minute after the start NiFi had read all of them, the lag of 11 and 5 is just the newest trades. Nothing was lost.
