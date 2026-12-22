# Cryptocurrencies and Traditional Markets

Hanna Szczerbińska, Zuzanna Zalewska


## Introduction

In this project we built a system that collects cryptocurrency trades and compares them with traditional markets. Our main question was how cryptocurrency prices, volatility and trading activity relate to traditional market conditions. The system collects live trades of Bitcoin and Ether from Coinbase. Additionally, it downloads daily prices of stock and gold funds and the US Federal Reserve interest rate from Alpha Vantage. Everything is saved in HDFS, Spark computes the analyses and saves the results in HBase so they can be read quickly without computing everything again. Our aim is to check:

- if cryptocurrencies go up and down together with the stock market and gold,
- how much more volatile (so more risky) cryptocurrencies are than traditional investments,
- how cryptocurrencies react when the Fed changes interest rates. 

## Data

### Sources

We use two sources, Coinbase (<https://docs.cdp.coinbase.com/exchange>) for BTC-USD and ETH-USD and Alpha Vantage (<https://www.alphavantage.co/documentation/>) for traditional markets. The main difference between them is how the data comes. Trades come all the time as small JSON messages through a WebSocket. Prices and the interest rate are downloaded with REST requests. For the batch data we take the period from 1 January 2017. Trades have no history and we only get them while our system is running, so trade-level analyses (hourly statistics) cover only the period in which the system is running. [Table](#tbl-datasets) summarizes all four datasets.

| Dataset | Source | Type | Refresh | Records collected |
|---|---|---|---|---|
| Cryptocurrency trades | Coinbase WebSocket (`matches`) | stream | all the time | 2 739 427 (16 to 21 December 2026) |
| Cryptocurrency daily prices | Coinbase REST (`candles`) | batch | history from 2017 once, then daily | 7282 (one candle per day for each pair from 1 January 2017) |
| Stock and gold prices (QQQ, SPY, GLD) | Alpha Vantage (`TIME_SERIES_WEEKLY`, `TIME_SERIES_DAILY`) | batch | weekly history once, then daily | 3982 weekly, 100 daily per symbol |
| Fed interest rate | Alpha Vantage (`FEDERAL_FUNDS_RATE`) | batch | daily | 26 468 (from 1954) |

<!-- Table: Datasets used in the project. {#tbl-datasets} -->

### Attributes

Each dataset has a fixed set of attributes, described below together with example values taken from API responses.

The most detailed dataset is the trade stream, in which every record describes a single trade executed on Coinbase ([Table](#tbl-trades)). It is the only dataset available at the level of single trades, so it is the basis for the hourly statistics and for measuring trading activity.

| Attribute | Type | Description | Example |
|---|---|---|---|
| `trade_id` | integer | trade identifier, unique within a pair | `1121905539` |
| `product_id` | string | trading pair | `BTC-USD` |
| `price` | decimal | trade price in USD | `68879.56` |
| `size` | decimal | traded amount in BTC / ETH | `0.00071857` |
| `side` | string | side of the order waiting in the order book: `sell` means the trade was initiated by a buyer, `buy` means it was initiated by a seller | `sell` |
| `sequence` | integer | message sequence number, used to detect gaps and duplicates | `139314503178` |
| `time` | timestamp (UTC) | trade time, microsecond precision | `2026-11-13T17:59:48.591157Z` |

<!-- Table: Attributes of crypto trades. {#tbl-trades} -->

Daily prices summarize all trades of one pair in a single day as a so called candle: the opening, highest, lowest and closing price, together with the traded volume ([Table](#tbl-crypto-daily)).

| Attribute | Type | Description | Example |
|---|---|---|---|
| `product_id` | string | trading pair (added during ingestion) | `BTC-USD` |
| `time` | integer (Unix time, UTC) | start of the day | `1483228800` (2017-01-01) |
| `low` | decimal | lowest price of the day in USD | `964.37` |
| `high` | decimal | highest price of the day in USD | `1000.00` |
| `open` | decimal | first price of the day in USD | `973.37` |
| `close` | decimal | last price of the day in USD | `992.95` |
| `volume` | decimal | traded amount in BTC / ETH | `4421.50` |

<!-- Table: Attributes of crypto daily prices. {#tbl-crypto-daily} -->

Stock and gold prices have the same structure, but they describe exchange-traded funds ([Table](#tbl-market)). They are the traditional market benchmarks against which the behavior of cryptocurrencies is compared.

| Attribute | Type | Description | Example |
|---|---|---|---|
| `symbol` | string | exchange-traded fund: `QQQ` (Nasdaq-100 index), `SPY` (S&P 500 index), `GLD` (gold price) | `SPY` |
| `date` | date (New York time) | trading day; for weekly data, the last trading day of the week | `2026-11-12` |
| `open` | decimal | opening price in USD | `753.98` |
| `high` | decimal | highest price in USD | `763.04` |
| `low` | decimal | lowest price in USD | `753.67` |
| `close` | decimal | closing price in USD | `757.12` |
| `volume` | integer | number of shares traded | `37460594` |

<!-- Table: Attributes of stock and gold prices. {#tbl-market} -->

The simplest dataset is the effective federal funds rate, with one value per day ([Table](#tbl-fed)). The rate changes rarely, but every change affects all markets at once, which makes it a natural reference point for comparing how cryptocurrencies and traditional assets react to the same event.

| Attribute | Type | Description | Example |
|---|---|---|---|
| `date` | date | day | `2026-11-11` |
| `value` | decimal | effective federal funds rate, % per year | `3.88` |

<!-- Table: Attributes of the Fed interest rate. {#tbl-fed} -->

### Joining the datasets and API limits

The datasets are joined by date. Coinbase reports time in UTC and Alpha Vantage in New York time, so both are unified to a common date during processing. Days without a stock market session, such as weekends and holidays, are filled with the last known value. Coinbase requires no API key, while Alpha Vantage requires a free API key and allows 25 requests per day. Free daily stock prices cover only the last 100 days, which is why the stock history in [Table](#tbl-datasets) is based on weekly prices.

## Architecture

We used the batch layer and the serving layer of the Lambda architecture shown in [Figure](#fig-architecture). NiFi gets the data from the three sources and sends it to Kafka. Another NiFi flow reads it from Kafka and saves it in HDFS as Avro files. This is our master data set. Spark cleans this data and saves it as Parquet, which we can also query in Hive (batch layer). Then Spark computes the batch views and saves them in HBase (serving layer), and we read them in Jupyter. Everything runs on our laptop in Docker Compose.

```mermaid
flowchart LR
    CBWS[Coinbase WebSocket<br/>trade stream]
    CBREST[Coinbase REST<br/>daily prices]
    AV[Alpha Vantage<br/>stocks, gold, Fed rate]

    NIFI[Apache NiFi<br/>ingestion, validation,<br/>JSON → Avro]
    KAFKA[Apache Kafka<br/>buffer, dlq]
    RAW[HDFS<br/>raw data, Avro]
    BATCH[HDFS + Hive<br/>Parquet tables]
    SPARK[Apache Spark<br/>cleaning, batch views]
    HBASE[Apache HBase<br/>serving layer]
    NB[Jupyter<br/>visualization]

    CBWS --> NIFI
    CBREST --> NIFI
    AV --> NIFI
    NIFI --> KAFKA --> RAW --> SPARK --> BATCH
    BATCH --> SPARK --> HBASE --> NB
```
<!-- Figure: Architecture of the system. {#fig-architecture} -->

Spark computes the results in batches, we run the jobs by hand after new data comes in. Our questions are about long periods (correlations over months, volatility, reactions to Fed decisions), so we don't need results from the last second. Kafka is between NiFi and HDFS, because HDFS doesn't like many tiny files and trades come one by one. In Kafka they can wait until NiFi merges them into bigger files. Kafka also keeps the trades when the part that writes to HDFS stops so we don't lose anything. Wrong records go to a separate topic `dlq`, where we can look at them later. We don't change the raw data in HDFS, Spark saves the cleaned data separately. If we find a bug in the cleaning, we can just run Spark again on the raw data. Downloading everything again is not possible, because there is no history of live trades and Alpha Vantage allows only 25 requests per day. The results are in HBase (read by key). Jupyter doesn't have to run Spark to show a chart.

[Table](#tbl-technologies) shows what each tool does in our system. Only NiFi connects to the APIs and only Spark changes the data after it is saved.

| Technology | What it does |
|---|---|
| Apache NiFi | gets data from the APIs, checks it, sends bad records to `dlq`, moves data from Kafka to HDFS |
| Apache Kafka | buffer between NiFi and HDFS |
| Apache Hadoop (HDFS) | raw data (Avro) and cleaned data (Parquet) |
| Apache Hive | SQL tables on the Parquet files |
| Apache Spark | cleaning the data, analyses, saving results to HBase |
| Apache HBase | keeps the results, reading by key |
| Jupyter | charts |
| Docker Compose | runs all the containers |

<!-- Table: Technologies used in the project. {#tbl-technologies} -->

The whole system is seven containers in Docker Compose, shown in [Figure](#fig-docker). 

![Containers of the system running in Docker Compose.](img/docker_ps.png){#fig-docker width=100%}

## Implementation

### Data ingestion with NiFi

All flows are in one process group `crypto_pipeline`, which has four groups inside. We exported it to `nifi/crypto_pipeline.json`.

One of the groups is `coinbase_trades` with 8 processors which connects to Coinbase with a WebSocket. After connecting it sends a message that subscribes to the `matches` channel for BTC-USD and ETH-USD. `EvaluateJsonPath` takes the fields we need from every message. `Route trades` keeps only messages of type `match`, other messages (for example the confirmation of the subscription) are dropped. `Build trade record` makes a flat JSON with the fields from [Table](#tbl-trades). Trades go to the `crypto_trades` topic with the pair as the key, and messages that are not valid JSON go to `dlq`. When NiFi is restarted, the flow connects again by itself.

Second gorup is `coinbase_prices` which downloads daily candles. It has 11 processors. `Backfill trigger` makes a list of requests for the history from 2017. Coinbase gives at most 300 candles in one answer, so we split the history into parts of about 280 days. `Daily trigger` runs every night at 00:15 UTC and asks for the day before. We send at most one request per second. `Check response` checks if the answer has candles. Wrong answers (for example `{"message":"NotFound"}`) go to `dlq`, empty answers (a day without trades) are dropped. Good answers are changed with JOLT into one JSON per candle, with `product_id` added, and go to `crypto_prices`.

Next one is `alpha_vantage`  downloading the market data using 15 processors. `Daily trigger` runs every day at 22:30 UTC, after the US market is closed, and asks for daily prices of QQQ, SPY and GLD and for the Fed rate. `Backfill trigger` for the weekly history is disabled, we ran it once by hand. Because of the limit of 25 requests per day, `Space out calls` sends one request every 15 seconds and `Daily cap` lets through at most 20 requests in 24 hours. When Alpha Vantage has no data for us (for instance  the limit is used up), it still answers with status 200, just with a text message instead of prices. So `Check response` looks for `"Note"`, `"Information"` or `"Error Message"` in the answer and sends these answers to `dlq`. Good answers are split into one record per day and go to `market_data`. The key is the name of the dataset: `market_weekly`, `market_daily` or `fed_rate`.

Last group of 18 processors is `kafka_to_hdfs` that reads the topics, each with its own consumer group (`nifi-hdfs`, `nifi-hdfs-market`, `nifi-hdfs-prices`). Records are merged into bigger files, for trades every 15 minutes or 10 000 records, for the rest every 2 minutes. Then they are converted from JSON to Avro with a fixed schema and saved in HDFS, in a directory for every day. Records that can't be converted go to `dlq`.

### Kafka

The topics are created at start by `kafka/create_topics.sh`. Detailed information about them is shown in [Table](#tbl-topics).

| Topic | Partitions | Retention | Content |
|---|---|---|---|
| `crypto_trades` | 2 | 7 days | trades, key = pair, so every pair has its own partition |
| `crypto_prices` | 1 | 7 days | daily candles |
| `market_data` | 1 | 7 days | stock prices and Fed rate, key = dataset |
| `dlq` | 1 | 30 days | bad records from all flows |

<!-- Table: Kafka topics. {#tbl-topics} -->

We put Kafka between collecting and saving the data. If HDFS or the flow that writes to it stops, the trades wait in Kafka and NiFi saves them later so nothing is lost. We checked this in the tests.

### Storage in HDFS and Hive

We keep raw and cleaned data in HDFS ([Table](#tbl-storage)). The raw data is our master data set. It keeps everything we got, without changes, as Avro files in a directory for every source and day. Avro saves data row by row, which fits records that come one by one. We can't download live trades again, so thanks to it we can rebuild the cleaned data from the start if something goes wrong. The cleaned data is saved as Parquet. Trades are also partitioned by day and pair, so a query about one day or one pair reads only those files. In Hive we made external tables on these files, in the database `crypto`.

| Data | Path | Format | Content |
|---|---|---|---|
| raw | `/data/raw/coinbase_trades/<day>/` | Avro | trades |
| raw | `/data/raw/coinbase_prices/<day>/` | Avro | daily candles |
| raw | `/data/raw/alphavantage_<dataset>/<day>/` | Avro | `market_weekly`, `market_daily`, `fed_rate` |
| cleaned | `/data/processed/trades/day=…/product_id=…/` | Parquet | table `crypto.trades` |
| cleaned | `/data/processed/<dataset>/` | Parquet | tables `crypto.crypto_daily`, `crypto.market_weekly`, `crypto.market_daily`, `crypto.fed_rate` |

<!-- Table: Data in HDFS. {#tbl-storage} -->

### Processing in Spark

Our script `spark/trades_to_parquet.py` reads all raw trades. It changes `price` and `size` to numbers and `time` to a timestamp, and adds the `day` column (in UTC). Then it removes records with empty fields, with price or size not above zero, with a wrong `side`, and duplicates of `(product_id, trade_id)`. The rest is saved as Parquet. `spark/batch_to_parquet.py` does the same with the candles and the Alpha Vantage data. It also keeps only data from 1 January 2017 and removes days that were downloaded twice. Finally we have `spark/build_views.py` which computes the batch views and saves them in HBase through its REST API:

- `daily_view`, one row for every day from 2017: candles, daily returns and 30-day volatility of BTC and ETH, closing prices, returns and volatility of QQQ, SPY and GLD (for weekends and holidays the last known price), the Fed rate, and a summary of our trades from that day (number of trades, volume, VWAP, volume bought and sold),
- `correlations`: rolling correlation of BTC and ETH returns with each fund, in weekly windows of 12, 26 and 52 weeks and daily windows of 14 and 30 days, plus the volatility of both and how many times bigger the crypto one is,
- `hourly_stats`: for every pair and hour the number of trades, volume, VWAP, open, high, low and close price, standard deviation of the price and the part of the volume started by buyers.

### HBase

[Table](#tbl-hbase) shows the three HBase tables, one for every batch view. In `daily_view` the row key is the date, so all data from one day is in one row. In `correlations` and `hourly_stats` the row key starts with the pair and ends with the date, so the rows of one pair are next to each other and sorted by time.

| Table | Row key | Column families |
|---|---|---|
| `daily_view` | `yyyyMMdd` | `crypto`, `market`, `macro`, `trades` |
| `correlations` | `pair#asset#window#yyyyMMdd` | `stats` |
| `hourly_stats` | `pair#yyyyMMddHH` | `stats` |

<!-- Table: HBase tables. {#tbl-hbase} -->

### Visualization in Jupyter

TODO

## Results

TODO

## Testing

We wrote functional tests for every part of the system, 26 tests in total. The full descriptions are in the `tests` folder, one file for each component. Below we go through them in the same order as the data flows through the system: Kafka, NiFi, HDFS, Spark, Hive and HBase. For every test we show the command we ran and a screenshot from our run.
### Kafka

First we checked if Kafka created all four topics with the settings we planned. We used `kafka-topics.sh` to describe them:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --describe --exclude-internal
```

![Kafka topics with their partitions, replication factor and retention.](../tests/img/kafka_topics.png){width=100%}

All four topics are there. `crypto_trades` has 2 partitions and the others have 1. Replication factor is 1, because we have only one broker. Messages are kept for 7 days and in `dlq` for 30 days, so we have more time to look at bad messages.

Next we looked at the messages that NiFi sends to `crypto_trades`. We read five of them with the console consumer, with `print.key=true` so we can also see the key:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic crypto_trades \
  --max-messages 5 --property print.key=true
```

![Five trades from crypto_trades with their keys.](../tests/img/kafka_message_format.png){width=100%}

Every message has exactly the fields from [Table](#tbl-trades) and the key is the same as `product_id`. Five messages is not much, so we also read 10 000 and counted how often each field and each pair of key and `product_id` appears:

![Fields and keys counted in 10 000 messages.](../tests/img/kafka_message_format_10000.png){width=100%}

Every field shows up 10 000 times, there are no other fields and the key always matches `product_id`.

Because the pair is the key, all trades of one pair should go to the same partition. We read the newest messages from each partition separately:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic crypto_trades \
  --partition 0 --offset latest --max-messages 3 --property print.key=true
```

![Newest messages in partition 0 and partition 1.](../tests/img/kafka_partitions.png){width=100%}

Partition 0 has only ETH-USD and partition 1 only BTC-USD. We repeated it on 20 000 messages, counting how many messages of each pair are in each partition:

![Pairs and partitions counted in 20 000 messages.](../tests/img/kafka_partitions_20000.png){width=100%}

There are only two combinations, 8342 ETH-USD messages in partition 0 and 11 658 BTC-USD in partition 1, so nothing went to the wrong partition.

### NiFi: Coinbase trades

We opened the `coinbase_trades` group in the NiFi UI to check that all processors run and data goes through them. The counters show the last 5 minutes.

![The coinbase_trades flow in NiFi.](../tests/img/nifi_coinbase_trades.png){width=100%}

All 8 processors are running without warnings. In 5 minutes 2054 messages came from Coinbase and 2053 trades went to Kafka. The one missing message was not a trade, so `Route trades` dropped it. `Publish dlq` got nothing.

Then we made sure that no trades end up in `dlq`. We checked how many messages are in `dlq` and counted the records with `trade_id` (trades) and with `date` (market data) in them:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server localhost:9092 --topic dlq
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic dlq --from-beginning \
  --max-messages 3 | grep -o '"trade_id"\|"date"' | sort | uniq -c
```

![Content of dlq.](../tests/img/nifi_dlq.png){width=100%}

There were 3 messages in `dlq` and no trades in them. They had weekly records from Alpha Vantage that got there because of a bug in `kafka_to_hdfs` (the market data consumer did not set the message key). We fixed the bug and these records are now in HDFS.

The last NiFi test for trades was a restart. We checked the offsets of `crypto_trades`, restarted NiFi and checked the offsets again after about 2 minutes, twice, 30 seconds apart:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server localhost:9092 --topic crypto_trades
docker compose restart nifi
```

![Offsets of crypto_trades before and after the NiFi restart.](../tests/img/nifi_restart.png){width=100%}

Before the restart the offsets were 298 902 and 1 823 108, after it 299 434 and 1 825 455, and 30 seconds later 299 492 and 1 825 560. NiFi started the flow by itself and trades kept coming.

### HDFS

We checked that the namenode is running and the datanode is connected to it, with `hdfs dfsadmin -report` and in the web UI at <http://localhost:9870>:

```bash
docker compose exec namenode hdfs dfsadmin -report | head -20
```

![HDFS report.](../tests/img/hdfs_report.png){width=100%}

![HDFS web UI.](../tests/img/hdfs_web_ui.png){width=100%}

There is free space, no missing or corrupt blocks and one live datanode.

At the first start our script `hdfs/create_dirs.sh` creates the directories for the data. We listed them:

```bash
docker compose exec namenode hdfs dfs -ls /data/raw /data/processed /user/hive
```

![Directories in HDFS and their owners.](../tests/img/hdfs_directories.png){width=100%}

All five raw directories are there and belong to `nifi`, because NiFi writes to HDFS as this user. The directories in `/data/processed` belong to `spark` and `/user/hive` to `hive`.

### NiFi: trades from Kafka to HDFS

The `kafka_to_hdfs` flow should save the trades as Avro files, about one every 15 minutes, in a directory for each day. We listed the day directories and the files of one day:

```bash
docker compose exec namenode hdfs dfs -ls /data/raw/coinbase_trades
docker compose exec namenode hdfs dfs -ls /data/raw/coinbase_trades/2026-12-19
```

![Day directories of the trades.](../tests/img/hdfs_trades_days.png){width=100%}

![Trade files from 19 December.](../tests/img/hdfs_trades_files.png){width=100%}

There is a directory for every day and the files come every 15 minutes.

To check that the files are really Avro with our schema, we printed the beginning of one file. 

```bash
docker compose exec namenode hdfs dfs -head \
  /data/raw/coinbase_trades/2026-12-16/trades_20261216_161829.avro | strings | head -3
```

![Beginning of an Avro file with the schema.](../tests/img/avro_schema.png){width=100%}

The file starts with the Avro header and our `Trade` record.

The most important test of this part was about Kafka as a buffer. If writing to HDFS stops, the trades should wait in Kafka and nothing should be lost. We stopped the `kafka_to_hdfs` group in NiFi for 2 minutes and watched the consumer lag, so the number of messages NiFi hasn't read yet:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group nifi-hdfs
```

Before stopping the group the lag was 0:

![Lag before stopping kafka_to_hdfs.](../tests/img/buffer_before.png){width=100%}

After 2 minutes with the group stopped, 1165 trades were waiting in Kafka (990 + 175):

![Lag while kafka_to_hdfs was stopped.](../tests/img/buffer_stopped.png){width=100%}

30 seconds after starting the group again NiFi had read all of them. The lag of 11 and 5 is just the newest trades:

![Lag after starting kafka_to_hdfs again.](../tests/img/buffer_after.png){width=100%}

### NiFi: Alpha Vantage

In the `alpha_vantage` group all processors are running without warnings. Only `Backfill trigger` is disabled, because we downloaded the weekly history once, by hand.

![The alpha_vantage flow in NiFi.](../tests/img/nifi_alpha_vantage.png){width=100%}

To check the records in `market_data` we wrote a small script, `tests/validate_market_data.py`. It checks the fields, the date format, that prices are numbers, that `low` and `high` make sense and that there are no duplicates. We read the records with the console consumer and passed them to the script:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic market_data --partition 0 \
  --offset 3982 --max-messages 30750 --property print.key=true \
  | python3 tests/validate_market_data.py
```

![Result of the validator.](../tests/img/av_validator.png){width=100%}

All 30 750 records are correct. Next we listed the files in HDFS:

```bash
docker compose exec namenode hdfs dfs -ls -R /data/raw/alphavantage_market_weekly \
  /data/raw/alphavantage_market_daily /data/raw/alphavantage_fed_rate
```

![Alpha Vantage files in HDFS.](../tests/img/hdfs_alphavantage.png){width=100%}

All three datasets are there, in day directories. To make sure no records were lost on the way, we counted the records in these files with a short Spark script and compared them with the numbers from Kafka:

```bash
docker compose exec spark /opt/spark/bin/spark-submit --master "local[2]" \
  --packages org.apache.spark:spark-avro_2.12:3.5.6 \
  /opt/spark-apps/count_market_data.py 2>/dev/null | grep records
```

![Number of Alpha Vantage records in HDFS.](../tests/img/av_counts.png){width=100%}

The numbers are the same as in Kafka (3982 weekly, 300 daily and 26 468 Fed rate records), also for each symbol.

At the end we tested what happens when Alpha Vantage returns an error. It answers with status 200 even then, just with a message instead of prices. In `Daily trigger` we changed the request to a symbol that does not exist, `function=TIME_SERIES_DAILY&symbol=XXXXX`, ran it once and put the old text back.

![Publish dlq got one message.](../tests/img/nifi_av_dlq.png){width=100%}

![The offset of dlq went from 4 to 5.](../tests/img/av_dlq_offset.png){width=100%}

![The error message in dlq.](../tests/img/av_dlq_message.png){width=100%}

`Publish dlq` got one message, the offset of `dlq` went from 4 to 5 and the new message is the error `"Error Message": "Invalid API call..."` with the key `alpha_vantage`. `Check response` recognized that there was no data and nothing went to `market_data`.

### NiFi: Coinbase daily prices

After the first start of `coinbase_prices` the backfill downloaded the whole history. We checked how many candles are in Kafka, looked at two of them and at the files in HDFS:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server localhost:9092 --topic crypto_prices
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic crypto_prices --from-beginning --max-messages 2
docker compose exec namenode hdfs dfs -ls -R /data/raw/coinbase_prices
```

![Candles in Kafka and HDFS.](../tests/img/prices_kafka_hdfs.png){width=100%}

There are exactly 7282 candles, one for each day and pair from 1 January 2017, with all fields, and they were saved in HDFS.

Like for Alpha Vantage, we also sent a wrong request. In `Daily trigger` we changed the pair to `XXX-USD`, which does not exist on Coinbase, and ran it once:

![Publish dlq got one message.](../tests/img/nifi_prices_dlq.png){width=100%}

![The wrong request in dlq.](../tests/img/prices_dlq_message.png){width=100%}

Coinbase answered `{"message":"NotFound"}`, so NiFi sent our request to `dlq` (offset from 3 to 4) and nothing went to `crypto_prices`.

### Spark

We ran `trades_to_parquet.py`, which cleans the trades and saves them as Parquet:

```bash
docker compose exec spark /opt/spark/bin/spark-submit --master "local[2]" \
  --packages org.apache.spark:spark-avro_2.12:3.5.6 \
  /opt/spark-apps/trades_to_parquet.py 2>/dev/null | grep records
```

![Result of cleaning the trades.](../tests/img/spark_trades.png){width=100%}

From 2 739 427 trades Spark kept 2 730 681. We checked that all 8746 removed records are duplicates: there are exactly 2 730 681 different pairs of `product_id` and `trade_id` in the raw data, and no empty or wrong values.

Then we ran `batch_to_parquet.py` for the candles and the Alpha Vantage data:

```bash
docker compose exec spark /opt/spark/bin/spark-submit --master "local[2]" \
  --packages org.apache.spark:spark-avro_2.12:3.5.6 \
  /opt/spark-apps/batch_to_parquet.py 2>/dev/null | grep raw
```

![Result of cleaning the batch data.](../tests/img/spark_batch.png){width=100%}

All 7282 candles stayed. From the market data Spark removed the years before 2017 and the days that were downloaded twice. In `market_weekly` 1560 records are left, which is 3 symbols × 520 weeks.

At the end we checked that the cleaned data is in HDFS:

```bash
docker compose exec namenode hdfs dfs -du -h /data/processed
```

![Size of the cleaned data in HDFS.](../tests/img/hdfs_processed.png){width=100%}

All five datasets are there. 

### Hive

The Hive tables are external tables on the Parquet files, so Hive should see exactly as many rows as Spark saved. We counted the rows of all five tables in one query:

```bash
docker compose exec hive beeline -u jdbc:hive2://localhost:10000 --silent=true -e "
  SELECT 'trades', COUNT(*) FROM crypto.trades UNION ALL
  SELECT 'crypto_daily', COUNT(*) FROM crypto.crypto_daily UNION ALL
  SELECT 'market_weekly', COUNT(*) FROM crypto.market_weekly UNION ALL
  SELECT 'market_daily', COUNT(*) FROM crypto.market_daily UNION ALL
  SELECT 'fed_rate', COUNT(*) FROM crypto.fed_rate;" 2>/dev/null
```

![Number of rows in the Hive tables.](../tests/img/hive_counts.png){width=100%}

All numbers are the same as in Spark. We also checked the partitions of the `trades` table:

```bash
docker compose exec hive beeline -u jdbc:hive2://localhost:10000 --silent=true \
  -e "SHOW PARTITIONS crypto.trades;" 2>/dev/null | grep '|'
```

![Partitions of the trades table.](../tests/img/hive_partitions.png){width=100%}

There are 12 partitions, 6 days × 2 pairs, the same as the directories made by Spark.

### HBase

We ran `build_views.py`, which computes the batch views and saves them in HBase, and then counted the rows and read one day in the HBase shell:

```bash
docker compose exec spark /opt/spark/bin/spark-submit --master "local[2]" \
  /opt/spark-apps/build_views.py 2>/dev/null | grep hbase
```

```
count 'daily_view'
get 'daily_view', '20261218'
```

![Rows saved by Spark in HBase.](../tests/img/spark_hbase.png){width=100%}

![Number of rows in daily_view.](../tests/img/hbase_count.png){width=100%}

![The row of 18 December in daily_view.](../tests/img/hbase_get.png){width=100%}

Spark saved 3642 days in `daily_view`, 9756 rows in `correlations` and 108 hours in `hourly_stats`, and HBase also counts 3642 rows. The row of 18 December has data in all four column families, for example BTC closed at 45 696.65 USD, SPY at 727.39, the Fed rate was 4.14 and there were 731 726 BTC trades. With `describe` we checked that the table has the column families we planned:

![Description of the daily_view table.](../tests/img/hbase_describe.png){width=100%}

The last test checks if the results in HBase are correct. They are computed by Spark, so we counted the trades again in a different way, with SQL in Hive, for every day and pair and for every hour of 21 December:

```bash
docker compose exec hive beeline -u jdbc:hive2://localhost:10000 --silent=true -e "
  SELECT day, product_id, COUNT(*) FROM crypto.trades
  GROUP BY day, product_id ORDER BY day, product_id;" 2>/dev/null | grep '|'
```

and read the same numbers in HBase:

```
scan 'daily_view', {COLUMNS => ['trades:btc_trade_count', 'trades:eth_trade_count'], STARTROW => '20261216'}
scan 'hourly_stats', {COLUMNS => 'stats:trade_count', ROWPREFIXFILTER => 'BTC-USD#20261221'}
```

![Trades per day in Hive.](../tests/img/hive_trades_per_day.png){width=100%}

![Trades per day in HBase.](../tests/img/hbase_trades_per_day.png){width=100%}

![Trades per hour in Hive.](../tests/img/hive_trades_per_hour.png){width=100%}

![Trades per hour in HBase.](../tests/img/hbase_trades_per_hour.png){width=100%}

All 12 days and pairs and all 13 hours have the same numbers in Hive and HBase.

All 26 tests passed.

## Limitations

- The system runs on a laptop. When the laptop goes to sleep, Docker stops too, so there are gaps in the trades. For example on 20 December almost nothing was collected. The batch data is fine, because it is downloaded every day anyway.
- Alpha Vantage gives only 25 requests per day and daily prices only for the last 100 days, so the older stock history is weekly.

## Work division

[Table](#tbl-work) shows which parts of the project each of us did.

| Part | Zuzanna Zalewska | Hanna Szczerbińska |
|---|---|---|
| Docker Compose | ✓ | |
| Kafka | ✓ | |
| HDFS | ✓ | |
| NiFi: Coinbase trades | ✓ | |
| NiFi: Coinbase daily prices | | ✓ |
| NiFi: Alpha Vantage | | ✓ |
| NiFi: Kafka to HDFS | ✓ (trades) | ✓ (daily prices, market data) |
| Spark: cleaning the trades | ✓ | |
| Spark: cleaning the batch data | | ✓ |
| Hive | | ✓ |
| Spark: batch views | | ✓ |
| HBase | | ✓ |
| Tests | ✓ | |
| Report | ✓ | ✓ |

<!-- Table: Work division. {#tbl-work} -->

## Summary

TODO

## Running the system

We used Apache NiFi 1.28.1, Apache Kafka 3.9.2 (KRaft mode, without ZooKeeper), Apache Hadoop 3.4.1, Apache Hive 4.1.0, Apache Spark 3.5.6 and Apache HBase 2.6.4. All versions are set in `docker-compose.yml`.

Copy `.env.example` to `.env`, put the Alpha Vantage API key there and start the containers with `docker compose up -d`. Kafka topics, HDFS directories and HBase tables are created on the first start. Then import `nifi/crypto_pipeline.json` in NiFi at <http://localhost:8080/nifi>, type the password `changeit` in the `Java truststore` service and start the flows. The Spark jobs are run with `spark-submit` in the `spark` container, the commands are in `spark/README.md`.
