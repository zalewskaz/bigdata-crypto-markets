# NiFi tests: Alpha Vantage to Kafka and HDFS

## All processors are running

Goal: check if the `alpha_vantage` flow is set up correctly.

Steps: open the NiFi UI at <http://localhost:8080/nifi>, go into `crypto_pipeline` and then `alpha_vantage`.

Expected result: all processors running and no warnings. Only `Backfill trigger` is disabled, because we download the weekly history only once, by hand.

Confirmation:

![alpha_vantage flow](img/nifi_alpha_vantage.png)

Everything is running, no warnings, `Backfill trigger` is disabled. The counters are 0 because NiFi only shows the last 5 minutes and the data was downloaded earlier. That the data really went through is checked in the next tests.

## Records in Kafka are correct

Goal: check the records in `market_data`: right fields, dates in the right format, prices that are numbers, `low` not above `open` and `close`, `high` not below them, and no duplicates.

Steps: read the records with the console consumer and pass them to our script `tests/validate_market_data.py`. We skip the first 3982 messages, because the weekly history was downloaded twice before we changed `Backfill trigger`, and these are the second copy.
```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic market_data --partition 0 \
  --offset 3982 --max-messages 30750 --property print.key=true \
  | python3 tests/validate_market_data.py
```

Expected result: number of records and range of dates for each dataset and symbol, and `0 problem(s)`.

Confirmation:

![validator](img/av_validator.png)

All 30750 records are fine. It is the weekly history of QQQ and SPY from 1999 and GLD from 2004, the last 100 days of daily prices and the whole Fed rate history from 1954.

## Files are written to HDFS

Goal: check if the records are saved in HDFS as Avro files, in a separate directory for each dataset and day.

Steps:
```bash
docker compose exec namenode hdfs dfs -ls -R /data/raw/alphavantage_market_weekly \
  /data/raw/alphavantage_market_daily /data/raw/alphavantage_fed_rate
```

Expected result: directories `alphavantage_market_weekly`, `alphavantage_market_daily` and `alphavantage_fed_rate`, each with day directories and files named `<dataset>_<yyyyMMdd_HHmmss>_<id>.avro`.

Confirmation:

![HDFS files](img/hdfs_alphavantage.png)

All three datasets are there, in day directories and with correct file names.

## No records are lost between Kafka and HDFS

Goal: every record from Kafka should be in HDFS, nothing lost and nothing added.

Steps: we count the records in the Avro files with a small Spark script, `spark/count_market_data.py`, and compare the numbers with the validator output above.
```bash
docker compose exec spark /opt/spark/bin/spark-submit --master "local[2]" \
  --packages org.apache.spark:spark-avro_2.12:3.5.6 \
  /opt/spark-apps/count_market_data.py 2>/dev/null | grep records
```

Expected result: the same numbers as in Kafka, 3982 weekly records, 300 daily and 26468 for the Fed rate.

Confirmation:

![record counts](img/av_counts.png)

The numbers match the ones from Kafka, also per symbol (weekly GLD 1152, QQQ 1415, SPY 1415, daily 100 each), so no records were lost.

## An error from Alpha Vantage goes to dlq

Goal: when Alpha Vantage does not send data, it still answers with status 200, but with a JSON message instead of prices, for example `"Note"` or `"Information"` when the daily limit is used up, or `"Error Message"` for a wrong request. `Check response` should find such answers and send them to `dlq` instead of `market_data`.

Steps: before the test there were 4 messages in `dlq`. In NiFi we went into `crypto_pipeline` and then `alpha_vantage`, and in `Daily trigger` we changed the text to a request for a symbol that does not exist:
```
function=TIME_SERIES_DAILY&symbol=XXXXX
```
We ran `Daily trigger` once (Run Once) and then put the old text back. After that we checked `dlq`.
```bash
docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic dlq
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic dlq --partition 0 --offset 4 --max-messages 1 --property print.key=true
```

Expected result: `Publish dlq` gets 1 message, there are 5 messages in `dlq` and the new one is the error from Alpha Vantage with the key `alpha_vantage`.

Confirmation:

![Publish dlq in NiFi](img/nifi_av_dlq.png)

![dlq offset](img/av_dlq_offset.png)

![error in dlq](img/av_dlq_message.png)

`Publish dlq` got 1 message (152 bytes) and the offset of `dlq` went from 4 to 5. The new message has the key `alpha_vantage` and contains `"Error Message": "Invalid API call..."`, so `Check response` recognized that the answer has no data. Nothing went to `market_data`.
