from pyspark.sql import SparkSession
from pyspark.sql import functions as F

RAW_PATH = "hdfs://namenode:8020/data/raw/coinbase_trades/*/*.avro"
OUT_PATH = "hdfs://namenode:8020/data/processed/trades"

spark = SparkSession.builder.appName("trades_to_parquet").getOrCreate()
spark.conf.set("spark.sql.session.timeZone", "UTC")
spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")

raw = spark.read.format("avro").load(RAW_PATH)

# NiFi deletes raw folders older than 7 days, so we check which is the oldest one left
# (path looks like .../coinbase_trades/2026-12-16/trades_....avro)
first_raw_day = min(path.split("/")[-2] for path in raw.inputFiles())
print("oldest raw day:", first_raw_day)


trades = (
    raw.withColumn("price", F.col("price").cast("double"))
    .withColumn("size", F.col("size").cast("double"))
    .withColumn("time", F.to_timestamp("time"))
    .withColumn("day", F.to_date("time"))
)

clean = (
    trades.dropna()
    .filter((F.col("price") > 0) & (F.col("size") > 0))
    .filter(F.col("side").isin("buy", "sell"))
    .dropDuplicates(["product_id", "trade_id"])
)

clean.cache()
raw_count = raw.count()
clean_count = clean.count()
print("raw records:", raw_count)
print("clean records:", clean_count)
print("removed records:", raw_count - clean_count)

# the day before first_raw_day is only partly in raw, so we do not write it again
clean.filter(F.col("day") >= first_raw_day).write.mode("overwrite").partitionBy("day", "product_id").parquet(OUT_PATH)
clean.unpersist()

spark.stop()
