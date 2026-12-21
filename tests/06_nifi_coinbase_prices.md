# NiFi tests: Coinbase daily candles

## Candles go to Kafka and HDFS

Goal: the `coinbase_prices` flow should download daily candles for BTC-USD and ETH-USD from 1 January 2017, send them to the `crypto_prices` topic and from there save them in HDFS.

Steps: after the first start of the flow `Backfill trigger` downloaded the whole history. We checked how many candles are in Kafka, looked at two of them and at the files in HDFS.
```bash
docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic crypto_prices
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic crypto_prices --from-beginning --max-messages 2
docker compose exec namenode hdfs dfs -ls -R /data/raw/coinbase_prices
```

Expected result: one candle per day for each pair, so 2 × 3641 = 7282 candles (from 1 January 2017 to 20 December 2026). Every candle has `time`, `low`, `high`, `open`, `close`, `volume` and `product_id`. The candles are saved as Avro in HDFS.

Confirmation:

![candles in Kafka and HDFS](img/prices_kafka_hdfs.png)

There are exactly 7282 candles in `crypto_prices` and they have all fields. The first two are BTC-USD from 7 and 6 October 2017 (`time` is in seconds, 1507334400 is 2017-10-07). They are not from January, because Coinbase returns candles from the newest to the oldest in every request and the first request covered January to October 2017. All candles were saved in HDFS in one Avro file. Spark read 7282 records from this file too.

## A wrong request goes to dlq

Goal: when Coinbase does not return candles (for example because of a wrong request), the message should not be lost. `Call Coinbase REST` should send it to `dlq`, so we can see later what went wrong.

Steps: before the test there were 3 messages in `dlq`. In NiFi we went into `crypto_pipeline` and then `coinbase_prices`, and in `Daily trigger` we changed the text to a pair that does not exist on Coinbase:
```
XXX-USD|2026-12-01T00:00:00Z|2026-12-01T23:59:59Z
```
We ran `Daily trigger` once (Run Once) and then put the old text back. After that we checked `dlq` and asked Coinbase about the same pair ourselves.
```bash
docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic dlq
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic dlq --partition 0 --offset 3 --max-messages 1
curl -s "https://api.exchange.coinbase.com/products/XXX-USD/candles?granularity=86400&start=2026-12-01T00:00:00Z&end=2026-12-01T23:59:59Z"
```

Expected result: Coinbase answers with an error, `Publish dlq` gets 1 message and there are 4 messages in `dlq`. The new message is our wrong request.

Confirmation:

![Publish dlq in NiFi](img/nifi_prices_dlq.png)

![wrong request in dlq](img/prices_dlq_message.png)

`Publish dlq` got 1 message (49 bytes). In Kafka the offset of `dlq` went from 3 to 4 and the last message is exactly our request with `XXX-USD`. Coinbase answers `{"message":"NotFound"}` for this pair, so NiFi got an error (404) and sent the message to `dlq` instead of `crypto_prices`. Nothing went to `crypto_prices` and the rest of the flow worked as before.
