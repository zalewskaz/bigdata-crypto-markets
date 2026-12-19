# NiFi tests: Coinbase to Kafka

## All processors are running

Goal: check if the `coinbase_trades` flow is set up correctly and data really goes through it.

Steps: open the NiFi UI at <http://localhost:8080/nifi>, go into `crypto_pipeline` and then `coinbase_trades`, and look at the processors and their counters (they show the last 5 minutes).

Expected result: all 8 processors are running and there are no warnings. `Connect Coinbase WebSocket` sends out messages, `Publish crypto_trades` gets them, and `Publish dlq` gets nothing.

Confirmation:

![coinbase_trades flow](img/nifi_coinbase_trades.png)

All 8 processors are running without warnings. In 5 minutes 2054 messages came from Coinbase and 2053 trades went to `Publish crypto_trades`. The one missing message was not a trade, so `Route trades` dropped it. `Publish dlq` got 0 messages.

## Only trades go to Kafka and there are no trades in dlq

Goal: Coinbase also sends messages that are not trades, for example the confirmation of the subscription. `Route trades` should drop them, and only messages that are not valid JSON should go to `dlq`. We check that no trades end up in `dlq`.

Steps: the messages in `crypto_trades` were already checked in the Kafka test "Trades have the correct format". Here we look at `dlq`: how many messages are there and what is inside. We count records with the `trade_id` field (trades) and with the `date` field (market data).
```bash
docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic dlq
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic dlq --from-beginning --max-messages 3 | grep -o '"trade_id"\|"date"' | sort | uniq -c
```

Expected result: no `trade_id` in `dlq`.

Confirmation:

![dlq content](img/nifi_dlq.png)

There are 3 messages in `dlq`, but no trades in them. They hold 3982 weekly records from Alpha Vantage that got there because of a bug in `kafka_to_hdfs` (the consumer of market data did not set the message key). We fixed the bug and these records are now in HDFS.

## The flow starts again after a NiFi restart

Goal: after NiFi is restarted, the flow should connect to Coinbase again and keep sending trades, without us doing anything.

Steps: check the offsets of `crypto_trades` (number of messages in each partition), restart NiFi, wait about 2 minutes and check the offsets twice, 30 seconds apart.
```bash
docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic crypto_trades
docker compose restart nifi
docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic crypto_trades
```

Expected result: after the restart the offsets are higher than before and still growing.

Confirmation:

![NiFi restart](img/nifi_restart.png)

Before the restart the offsets were 298902 and 1823108. After it they were 299434 and 1825455, and 30 seconds later 299492 and 1825560. NiFi started the flow on its own and trades kept coming.
