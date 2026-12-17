# Tests: Apache Kafka

## Topics are created

**Goal:** We want to check if Kafka created all our four topics that we use in the project and if they have the settings we planned. It is the number of partitions, the replication factor and how long the messages are kept.

**Steps:** We run the `kafka-topics.sh` tool:
```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --exclude-internal
```

**Expected result:** We should see four topics. `crypto_trades` should have 2 partitions (one for each trading pair), and `crypto_prices`, `market_data` and `dlq` should have 1 partition. All topics have replication factor 1, because we have only one Kafka broker. Messages should be kept for 7 days (`retention.ms=604800000`), and in `dlq` for 30 days (`retention.ms=2592000000`), so that we have more time to look at the invalid messages.

**Confirmation**:

![Kafka topics](img/kafka_topics.png)

On the screenshot we can see all four topics with the expected number of partitions, replication factor and retention.

## Trades have the correct format

**Goal:** We want to check if the messages that NiFi sends to the `crypto_trades` topic contain exactly the seven trade attributes described in the report (`trade_id`, `product_id`, `price`, `size`, `side`, `sequence`, `time`), and if every message has the trading pair as its key.

**Steps:** We read five messages from the topic with the console consumer. The option `print.key=true` shows the key of each message before its value.
```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic crypto_trades --max-messages 5 --property print.key=true
```

**Expected result:** We should see five trades in JSON format. Every message should start with its key (`BTC-USD` or `ETH-USD`), which is the same as the `product_id` inside the message, and should have only the seven trade fields.

**Confirmation**:

![Kafka message format](img/kafka_message_format.png)

On the screenshot we can see five trades. Every message starts with the key `BTC-USD`, which is the same as `product_id`, and has only the seven trade fields.

To be sure, we also checked a bigger sample of 10,000 messages. To make the result easy to read, we aggregate it: the first command counts how many times each field name appears, and the second command counts the pairs of the key and `product_id`.
```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic crypto_trades --from-beginning --max-messages 10000 --property print.key=true \
  | grep -o '"[a-z_]*":' | sort | uniq -c
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic crypto_trades --from-beginning --max-messages 10000 --property print.key=true \
  | sed -E 's/^([A-Z-]+).*"product_id":"([A-Z-]+)".*/key=\1 product_id=\2/' | sort | uniq -c
```

![Kafka message format, 10000 messages](img/kafka_message_format_10000.png)

Each of the seven fields appears exactly 10,000 times and there are no other fields, so every message has all seven fields. The key is always the same as `product_id` (5,846 `BTC-USD` and 4,154 `ETH-USD` messages).

## Each trading pair goes to its own partition

**Goal:** We use the trading pair (`product_id`) as the key of the message. Kafka sends all messages with the same key to the same partition, so all trades of one pair should be in one partition. We want to check this, because thanks to it the trades of one pair are not mixed with the other pair and can be read in parallel.

**Steps:** We read the three newest messages from each partition separately. The option `--partition` chooses the partition and `--offset latest` starts reading from the newest messages.
```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic crypto_trades --partition 0 --offset latest --max-messages 3 --property print.key=true
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic crypto_trades --partition 1 --offset latest --max-messages 3 --property print.key=true
```

**Expected result:** Each partition should contain only one trading pair: all `ETH-USD` trades in partition 0 and all `BTC-USD` trades in partition 1.

**Confirmation**:

![Kafka partitions](img/kafka_partitions.png)

On the screenshot we can see that partition 0 contains only `ETH-USD` trades and partition 1 contains only `BTC-USD` trades.

Here we also repeated the check on a larger sample, this time 20,000 messages. Instead of printing every message, the command shows only how many messages of each pair are in each partition:
```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic crypto_trades --from-beginning --max-messages 20000 \
  --property print.partition=true --property print.key=true | awk '{print $1, $2}' | sort | uniq -c
```

![Kafka partitions, 20000 messages](img/kafka_partitions_20000.png)

There are only two combinations: 8,342 `ETH-USD` messages in partition 0 and 11,658 `BTC-USD` messages in partition 1, so no message went to the wrong partition.

We also noticed that inside one partition the trades are sometimes in a slightly different order than their `trade_id`. No trades are lost and in Spark we will sort them by `trade_id` and `time`.
