# NiFi flows

All flows are in one process group `crypto_pipeline`, saved in `crypto_pipeline.json`. It has two parts:

- `coinbase_trades` gets live trades from Coinbase and sends them to Kafka,
- `kafka_to_hdfs` reads the trades from Kafka and saves them in HDFS as Avro files.

Kafka is between the two parts (works as buffer) because if HDFS is not working the trades are waiting in Kafka and are saved later.

## coinbase_trades: Coinbase → Kafka

![coinbase_trades flow](img/coinbase_trades.png)

First NiFi connects to the Coinbase WebSocket and sends a subscribe message. After that Coinbase sends every BTC-USD and ETH-USD trade as a JSON message.

| Processor | Type | What it does |
|---|---|---|
| Connect Coinbase WebSocket | ConnectWebSocket | connects to `wss://ws-feed.exchange.coinbase.com`, checks the connection every 10 s |
| Build subscribe message | ReplaceText | after connecting, creates the message `{"type": "subscribe", "product_ids": ["BTC-USD", "ETH-USD"], "channels": ["matches"]}` |
| Send subscribe message | PutWebSocket | sends the subscribe message to Coinbase |
| Extract message fields | EvaluateJsonPath | copies fields from the JSON message to attributes (`msg.type`, `product_id`, `trade.id`, `trade.price`, ...) |
| Route trades | RouteOnAttribute | keeps only trades: `${msg.type:equals('match')}`, other messages are dropped |
| Build trade record | ReplaceText | builds a new JSON from the attributes with the 7 trade fields |
| Publish crypto_trades | PublishKafka_2_6 | sends the trade to the `crypto_trades` topic, the key is the trading pair |
| Publish dlq | PublishKafka_2_6 | sends messages that are not valid JSON to the `dlq` topic |

Controller services: `Java truststore` (certificates for the `wss://` connection) and `Coinbase WebSocket client` (address of Coinbase).

Example of a record in `crypto_trades`:

```json
{"trade_id":1189369530,"product_id":"BTC-USD","price":"42719.97","size":"0.00000002","side":"buy","sequence":142056649064,"time":"2026-12-16T16:04:44.418060Z"}
```

## kafka_to_hdfs: Kafka → HDFS

![kafka_to_hdfs flow](img/kafka_to_hdfs.png)

| Processor | Type | What it does |
|---|---|---|
| Consume crypto_trades | ConsumeKafka_2_6 | reads trades from the `crypto_trades` topic (group `nifi-hdfs`) |
| Merge trades | MergeContent | collects trades for 15 minutes into one file, so HDFS does not get many small files |
| Convert JSON to Avro | ConvertRecord | converts JSON to Avro, using `JsonTreeReader` with an Avro schema and `AvroRecordSetWriter` |
| Set file name | UpdateAttribute | sets the file name `trades_<yyyyMMdd_HHmmss>.avro` and the day of writing (UTC) |
| Write to HDFS | PutHDFS | saves the file to `/data/raw/coinbase_trades/<yyyy-mm-dd>/`, retries if writing fails |
| Publish dlq | PublishKafka_2_6 | sends records that cannot be converted to the `dlq` topic |

The Avro schema used by `JsonTreeReader`:

```json
{
  "type": "record", "name": "Trade", "namespace": "crypto",
  "fields": [
    {"name": "trade_id", "type": "long"},
    {"name": "product_id", "type": "string"},
    {"name": "price", "type": "string"},
    {"name": "size", "type": "string"},
    {"name": "side", "type": "string"},
    {"name": "sequence", "type": "long"},
    {"name": "time", "type": "string"}
  ]
}
```

`price`, `size` and `time` are kept as text, so the raw zone has exactly the values from Coinbase. They are converted to numbers and timestamps later in Spark.

## hdfs_cleanup: deleting old raw trades

Raw trades in HDFS are kept for 7 days, the same as in Kafka. Every day at 01:00 UTC this small flow deletes the folder from 8 days ago.

| Processor | Type | What it does |
|---|---|---|
| Daily trigger | GenerateFlowFile | starts the flow every day at 01:00 (cron `0 0 1 * * ?`) |
| Delete old trades | DeleteHDFS | deletes `/data/raw/coinbase_trades/<today minus 8 days>/` with all files inside |

The cleaned trades in `/data/processed/trades` are not deleted. `trades_to_parquet.py` overwrites only the days that are still in the raw folder, so older days stay in Parquet. Candles and Alpha Vantage data are not deleted, because they are small and the backfill was done only once.