from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

HDFS_BASE = "hdfs://namenode:8020"
MIN_DATE = "2017-01-01"

RAW_CRYPTO_PRICES = f"{HDFS_BASE}/data/raw/coinbase_prices/*/*.avro"

# Matches NiFi PutHDFS ("/data/raw/alphavantage_${kafka.key}/${hdfs.day}").
# If your HDFS uses "/data/raw/alphavantage/<dataset>/" like count_market_data.py,
# change the underscore below to a slash.
RAW_AV_PATTERN = f"{HDFS_BASE}/data/raw/alphavantage_{{dataset}}/*/*.avro"

OUT_BASE = f"{HDFS_BASE}/data/processed"

CRYPTO_PAIRS = ["BTC-USD", "ETH-USD"]
MARKET_SYMBOLS = ["QQQ", "SPY", "GLD"]


def read_raw_avro(spark, path):
    return spark.read.format("avro").load(path).withColumn("_source_file", F.input_file_name())


def dedup_latest(df, key_cols):
    w = Window.partitionBy(*key_cols).orderBy(F.col("_source_file").desc())
    return (
        df.withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .drop("_source_file", "_rn")
    )


def write_parquet(raw_df, clean_df, name):
    clean_df.cache()
    raw_count = raw_df.count()
    clean_count = clean_df.count()
    print(f"[{name}] raw: {raw_count}, clean: {clean_count}, removed: {raw_count - clean_count}")
    clean_df.write.mode("overwrite").parquet(f"{OUT_BASE}/{name}")
    clean_df.unpersist()


def process_crypto_daily(spark):
    raw = read_raw_avro(spark, RAW_CRYPTO_PRICES)

    typed = (
        raw.withColumn("date", F.to_date(F.from_unixtime(F.col("time"))))
        .withColumn("open", F.col("open").cast("double"))
        .withColumn("high", F.col("high").cast("double"))
        .withColumn("low", F.col("low").cast("double"))
        .withColumn("close", F.col("close").cast("double"))
        .withColumn("volume", F.col("volume").cast("double"))
    )

    valid = (
        typed.dropna(subset=["product_id", "date", "open", "high", "low", "close", "volume"])
        .filter(F.col("product_id").isin(CRYPTO_PAIRS))
        .filter(F.col("date") >= F.lit(MIN_DATE))
        .filter(
            (F.col("open") > 0)
            & (F.col("high") > 0)
            & (F.col("low") > 0)
            & (F.col("close") > 0)
            & (F.col("low") <= F.col("high"))
            & (F.col("volume") >= 0)
        )
    )

    clean = dedup_latest(valid, ["product_id", "date"]).select(
        "product_id", "date", "time", "open", "high", "low", "close", "volume"
    )
    write_parquet(raw, clean, "crypto_daily")


def process_market(spark, dataset_name):
    raw = read_raw_avro(spark, RAW_AV_PATTERN.format(dataset=dataset_name))

    typed = (
        raw.withColumn("date", F.to_date(F.col("date"), "yyyy-MM-dd"))
        .withColumn("open", F.col("open").cast("double"))
        .withColumn("high", F.col("high").cast("double"))
        .withColumn("low", F.col("low").cast("double"))
        .withColumn("close", F.col("close").cast("double"))
        .withColumn("volume", F.col("volume").cast("long"))
    )

    valid = (
        typed.dropna(subset=["symbol", "date", "open", "high", "low", "close", "volume"])
        .filter(F.col("symbol").isin(MARKET_SYMBOLS))
        .filter(F.col("date") >= F.lit(MIN_DATE))
        .filter(
            (F.col("open") > 0)
            & (F.col("high") > 0)
            & (F.col("low") > 0)
            & (F.col("close") > 0)
            & (F.col("low") <= F.col("high"))
            & (F.col("volume") >= 0)
        )
    )

    clean = dedup_latest(valid, ["symbol", "date"]).select(
        "symbol", "date", "open", "high", "low", "close", "volume"
    )
    write_parquet(raw, clean, dataset_name)


def process_fed_rate(spark):
    raw = read_raw_avro(spark, RAW_AV_PATTERN.format(dataset="fed_rate"))

    typed = raw.withColumn("date", F.to_date(F.col("date"), "yyyy-MM-dd")).withColumn(
        "value",
        F.when(F.trim(F.col("value")).isin("", "."), F.lit(None)).otherwise(
            F.col("value").cast("double")
        ),
    )

    valid = (
        typed.dropna(subset=["date", "value"])
        .filter(F.col("date") >= F.lit(MIN_DATE))
        .filter(F.col("value") >= 0)
    )

    clean = dedup_latest(valid, ["date"]).select("date", "value")
    write_parquet(raw, clean, "fed_rate")


def main():
    spark = SparkSession.builder.appName("batch_to_parquet").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    try:
        process_crypto_daily(spark)
        process_market(spark, "market_weekly")
        process_market(spark, "market_daily")
        process_fed_rate(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()