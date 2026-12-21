from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("count_market_data").getOrCreate()

weekly = spark.read.format("avro").load("hdfs://namenode:8020/data/raw/alphavantage_market_weekly/*/*.avro")
daily = spark.read.format("avro").load("hdfs://namenode:8020/data/raw/alphavantage_market_daily/*/*.avro")
fed = spark.read.format("avro").load("hdfs://namenode:8020/data/raw/alphavantage_fed_rate/*/*.avro")


def count_by_symbol(df):
    rows = df.groupBy("symbol").count().orderBy("symbol").collect()
    return ", ".join(row["symbol"] + " " + str(row["count"]) for row in rows)


print("market_weekly records:", weekly.count(), "(" + count_by_symbol(weekly) + ")")
print("market_daily records:", daily.count(), "(" + count_by_symbol(daily) + ")")
print("fed_rate records:", fed.count())

spark.stop()
