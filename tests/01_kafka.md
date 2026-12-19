# Kafka tests

## Topics are created

Goal: check if Kafka created all four topics we use in the project and if they have the settings we planned, so the number of partitions, the replication factor and how long the messages are kept.

Steps:
```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --exclude-internal
```

Expected result: four topics. `crypto_trades` has 2 partitions, one for each trading pair, and `crypto_prices`, `market_data` and `dlq` have 1. Replication factor is 1 everywhere, since we have only one broker. Messages are kept for 7 days (`604800000` ms), in `dlq` for 30 days (`2592000000` ms), so we have more time to look at bad messages.

Confirmation:

![Kafka topics](img/kafka_topics.png)

All four topics are there with the right partitions, replication factor and retention.

## Trades have the correct format

Goal: check if the messages that NiFi sends to `crypto_trades` have the seven trade fields from the report (`trade_id`, `product_id`, `price`, `size`, `side`, `sequence`, `time`) and if the key of every message is the trading pair.

Steps: we read five messages with the console consumer. `print.key=true` prints the key before the message.
```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic crypto_trades --max-messages 5 --property print.key=true
```

Expected result: five trades in JSON. Each line starts with the key (`BTC-USD` or `ETH-USD`), the same as `product_id` in the message, and there are only the seven fields.

Confirmation:

![Kafka message format](img/kafka_message_format.png)

Five BTC-USD trades, each with the key equal to `product_id` and only the seven fields.

Five messages is not much, so we also checked 10 000. Printing them all would be unreadable, so we count instead: the first command counts how often each field name appears, the second counts the pairs of key and `product_id`.
```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic crypto_trades --from-beginning --max-messages 10000 --property print.key=true \
  | grep -o '"[a-z_]*":' | sort | uniq -c
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic crypto_trades --from-beginning --max-messages 10000 --property print.key=true \
  | sed -E 's/^([A-Z-]+).*"product_id":"([A-Z-]+)".*/key=\1 product_id=\2/' | sort | uniq -c
```

![Kafka message format, 10000 messages](img/kafka_message_format_10000.png)

Every field shows up 10 000 times and there are no other fields. The key always matches `product_id` (5846 BTC-USD and 4154 ETH-USD messages).

## Each trading pair goes to its own partition

Goal: the trading pair is the message key, and Kafka puts messages with the same key into the same partition. So all trades of one pair should end up in one partition, and the two pairs should not be mixed.

Steps: we read the three newest messages from each partition separately (`--partition` picks the partition, `--offset latest` starts from the newest).
```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic crypto_trades --partition 0 --offset latest --max-messages 3 --property print.key=true
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic crypto_trades --partition 1 --offset latest --max-messages 3 --property print.key=true
```

Expected result: only ETH-USD in partition 0 and only BTC-USD in partition 1.

Confirmation:

![Kafka partitions](img/kafka_partitions.png)

Partition 0 has only ETH-USD trades, partition 1 only BTC-USD.

We repeated it on 20 000 messages, this time counting how many messages of each pair are in each partition:
```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic crypto_trades --from-beginning --max-messages 20000 \
  --property print.partition=true --property print.key=true | awk '{print $1, $2}' | sort | uniq -c
```

![Kafka partitions, 20000 messages](img/kafka_partitions_20000.png)

There are only two combinations, 8342 ETH-USD messages in partition 0 and 11658 BTC-USD in partition 1, so nothing went to the wrong partition.

One thing we noticed: inside a partition the trades are sometimes not in the order of `trade_id`. Nothing is missing, it is only the order, and in Spark we sort them by `trade_id` and `time` anyway.
