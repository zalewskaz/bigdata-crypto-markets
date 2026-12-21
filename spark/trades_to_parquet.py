from pyspark.sql import SparkSession
from pyspark.sql import functions as F

RAW_PATH = "hdfs://namenode:8020/data/raw/coinbase_trades/*/*.avro"
OUT_PATH = "hdfs://namenode:8020/data/processed/trades"

spark = SparkSession.builder.appName("trades_to_parquet").getOrCreate()
spark.conf.set("spark.sql.session.timeZone", "UTC")

raw = spark.read.format("avro").load(RAW_PATH)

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

clean.write.mode("overwrite").partitionBy("day", "product_id").parquet(OUT_PATH)
clean.unpersist()

spark.stop()
