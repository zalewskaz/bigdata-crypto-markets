import base64
import json
import math
import os

from pyspark.errors import AnalysisException
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

HDFS_BASE = os.environ.get("HDFS_BASE", "hdfs://namenode:8020")
PROCESSED_BASE = f"{HDFS_BASE}/data/processed"
HBASE_REST_URL = os.environ.get("HBASE_REST_URL", "http://hbase:8080").rstrip("/")
HBASE_BATCH_SIZE = int(os.environ.get("HBASE_BATCH_SIZE", "250"))
HBASE_WRITE_PARTITIONS = int(os.environ.get("HBASE_WRITE_PARTITIONS", "2"))

MIN_DATE = "2017-01-01"
CRYPTO_PAIRS = [("BTC-USD", "btc"), ("ETH-USD", "eth")]
MARKET_SYMBOLS = [("QQQ", "qqq"), ("SPY", "spy"), ("GLD", "gld")]

WEEKLY_WINDOWS = [("12w", 12), ("26w", 26), ("52w", 52)]
DAILY_WINDOWS = [("14d", 14), ("30d", 30)]


def read_parquet_or_none(spark, name):
    path = f"{PROCESSED_BASE}/{name}"
    try:
        df = spark.read.parquet(path)
    except AnalysisException:
        print(f"[{name}] not found at {path}, skipping.")
        return None
    if df.isEmpty():
        print(f"[{name}] is empty, skipping.")
        return None
    return df


def write_df_to_hbase(df, table_name, row_key_col, family_map, rest_url=HBASE_REST_URL):
    if df is None:
        print(f"[hbase:{table_name}] no data to write.")
        return

    available_cols = set(df.columns)
    col_specs = [
        (col_name, base64.b64encode(cf_qual.encode("utf-8")).decode("ascii"))
        for col_name, cf_qual in family_map.items()
        if col_name in available_cols
    ]

    endpoint = f"{rest_url}/{table_name}/fakerow"
    batch_size = HBASE_BATCH_SIZE

    def send_partition(rows):
        import urllib.error
        import urllib.request
        
        b64 = base64.b64encode
        batch = []

        def flush(items):
            payload = json.dumps({"Row": items}).encode("utf-8")
            req = urllib.request.Request(
                endpoint,
                data=payload,
                method="PUT",
                headers={
                    "Content-Type": "application/json",
                    "Accept": "application/json",
                },
            )
            try:
                with urllib.request.urlopen(req, timeout=30) as resp:
                    resp.read()
            except urllib.error.HTTPError as exc:
                body = exc.read().decode("utf-8", errors="replace")
                raise RuntimeError(
                    f"HBase REST PUT to {endpoint} failed ({exc.code}): {body}"
                ) from exc

        for row in rows:
            rk = row[row_key_col]
            if rk is None:
                continue

            cells = []
            for col_name, col_b64 in col_specs:
                val = row[col_name]
                if val is None:
                    continue
                if isinstance(val, bool):
                    val_str = "1" if val else "0"
                elif isinstance(val, int):
                    val_str = str(val)
                elif isinstance(val, float):
                    if math.isnan(val) or math.isinf(val):
                        continue
                    val_str = f"{val:.10f}".rstrip("0").rstrip(".")
                    if val_str in ("", "-0"):
                        val_str = "0"
                else:
                    val_str = str(val)

                cells.append(
                    {
                        "column": col_b64,
                        "$": b64(val_str.encode("utf-8")).decode("ascii"),
                    }
                )

            if cells:
                batch.append(
                    {
                        "key": b64(str(rk).encode("utf-8")).decode("ascii"),
                        "Cell": cells,
                    }
                )
                if len(batch) >= batch_size:
                    flush(batch)
                    batch = []

        if batch:
            flush(batch)

    df.cache()
    total = df.count()
    if total > 0:
        df.coalesce(HBASE_WRITE_PARTITIONS).foreachPartition(send_partition)
    print(f"[hbase:{table_name}] wrote {total} rows.")
    df.unpersist()


def build_daily_view(spark, crypto_daily, market_weekly, market_daily, fed_rate, trades):
    max_candidates = [
        d.agg(F.max("date")).first()[0]
        for d in (crypto_daily, market_daily, market_weekly, fed_rate)
        if d is not None
    ]
    max_candidates = [d for d in max_candidates if d is not None]
    if not max_candidates:
        return None
    max_date = max(max_candidates).isoformat()

    view = spark.sql(
        f"SELECT explode(sequence(to_date('{MIN_DATE}'), to_date('{max_date}'), interval 1 day)) AS date"
    )
    w_date = Window.orderBy("date")
    w_ffill = w_date.rowsBetween(Window.unboundedPreceding, 0)

    # Crypto daily OHLCV, simple returns, and 30-day annualized volatility (sqrt(365))
    if crypto_daily is not None:
        w_pair = Window.partitionBy("product_id").orderBy("date")
        w_pair_30 = w_pair.rowsBetween(-29, 0)
        prev_c = F.lag("close").over(w_pair)
        crypto_enriched = (
            crypto_daily.withColumn("ret", (F.col("close") - prev_c) / prev_c)
            .withColumn(
                "vol_30d",
                F.when(
                    F.count("ret").over(w_pair_30) >= 30,
                    F.stddev_samp("ret").over(w_pair_30) * F.lit(math.sqrt(365.0)),
                ),
            )
        )
        for pair, prefix in CRYPTO_PAIRS:
            part = crypto_enriched.filter(F.col("product_id") == pair).select(
                "date",
                F.col("open").alias(f"{prefix}_open"),
                F.col("high").alias(f"{prefix}_high"),
                F.col("low").alias(f"{prefix}_low"),
                F.col("close").alias(f"{prefix}_close"),
                F.col("volume").alias(f"{prefix}_volume"),
                F.col("ret").alias(f"{prefix}_return"),
                F.col("vol_30d").alias(f"{prefix}_vol_30d"),
            )
            view = view.join(part, on="date", how="left")

    # Traditional market closes: combine weekly + daily (daily wins on overlapping dates),
    # then forward-fill closes across weekends and holidays.
    market_parts = []
    if market_weekly is not None:
        market_parts.append(
            market_weekly.select("symbol", "date", "close")
            .withColumn("_prio", F.lit(1))
            .withColumn("_src", F.lit("weekly"))
        )
    if market_daily is not None:
        market_parts.append(
            market_daily.select("symbol", "date", "close")
            .withColumn("_prio", F.lit(2))
            .withColumn("_src", F.lit("daily"))
        )

    if market_parts:
        combined = market_parts[0]
        for p in market_parts[1:]:
            combined = combined.unionByName(p)
        w_dedup = Window.partitionBy("symbol", "date").orderBy(F.col("_prio").desc())
        market_levels = (
            combined.withColumn("_rn", F.row_number().over(w_dedup))
            .filter(F.col("_rn") == 1)
            .drop("_rn")
        )

        # Daily source flag (highest-priority bar observed on each date)
        day_src = (
            market_levels.groupBy("date")
            .agg(F.max("_prio").alias("_max_prio"))
            .select(
                "date",
                F.when(F.col("_max_prio") == 2, F.lit("daily"))
                .otherwise(F.lit("weekly"))
                .alias("_raw_src"),
                F.when(F.col("_max_prio") == 2, F.lit(1))
                .otherwise(F.lit(0))
                .alias("is_trading_day"),
            )
        )
        view = (
            view.join(day_src, on="date", how="left")
            .withColumn("market_source", F.coalesce(F.col("_raw_src"), F.lit("ffill")))
            .withColumn("is_trading_day", F.coalesce(F.col("is_trading_day"), F.lit(0)))
            .drop("_raw_src")
        )

        for sym, prefix in MARKET_SYMBOLS:
            lvl = market_levels.filter(F.col("symbol") == sym).select(
                "date", F.col("close").alias(f"_{prefix}_raw_close")
            )
            view = (
                view.join(lvl, on="date", how="left")
                .withColumn(
                    f"{prefix}_close",
                    F.last(f"_{prefix}_raw_close", ignorenulls=True).over(w_ffill),
                )
                .drop(f"_{prefix}_raw_close")
            )

    # ETF daily returns and 30-trading-day annualized volatility (sqrt(252)), NOT forward-filled
    if market_daily is not None:
        w_sym = Window.partitionBy("symbol").orderBy("date")
        w_sym_30 = w_sym.rowsBetween(-29, 0)
        prev_m = F.lag("close").over(w_sym)
        md_enriched = (
            market_daily.withColumn("ret", (F.col("close") - prev_m) / prev_m)
            .withColumn(
                "vol_30d",
                F.when(
                    F.count("ret").over(w_sym_30) >= 30,
                    F.stddev_samp("ret").over(w_sym_30) * F.lit(math.sqrt(252.0)),
                ),
            )
        )
        for sym, prefix in MARKET_SYMBOLS:
            part = md_enriched.filter(F.col("symbol") == sym).select(
                "date",
                F.col("ret").alias(f"{prefix}_return"),
                F.col("vol_30d").alias(f"{prefix}_vol_30d"),
            )
            view = view.join(part, on="date", how="left")

    # Fed funds rate (forward-filled) + daily change flag
    if fed_rate is not None:
        fed_raw = fed_rate.select("date", F.col("value").alias("_fed_raw"))
        view = (
            view.join(fed_raw, on="date", how="left")
            .withColumn("fed_rate", F.last("_fed_raw", ignorenulls=True).over(w_ffill))
            .drop("_fed_raw")
        )
        prev_fed = F.lag("fed_rate").over(w_date)
        view = view.withColumn("fed_rate_change", F.col("fed_rate") - prev_fed).withColumn(
            "is_rate_change_day",
            F.when(
                F.col("fed_rate_change").isNotNull() & (F.abs(F.col("fed_rate_change")) > 1e-9),
                F.lit(1),
            ).otherwise(F.lit(0)),
        )

    # Daily live-trade rollups (populated only for dates with captured stream trades)
    if trades is not None:
        daily_trades = trades.groupBy(F.col("day").alias("date"), "product_id").agg(
            F.count("*").alias("trade_count"),
            F.sum("size").alias("volume_base"),
            F.sum(F.col("price") * F.col("size")).alias("volume_usd"),
            F.when(
                F.sum("size") > 0,
                F.sum(F.col("price") * F.col("size")) / F.sum("size"),
            ).alias("vwap"),
            F.sum(F.when(F.col("side") == "sell", F.col("size")).otherwise(F.lit(0.0))).alias(
                "buy_init_vol"
            ),
            F.sum(F.when(F.col("side") == "buy", F.col("size")).otherwise(F.lit(0.0))).alias(
                "sell_init_vol"
            ),
        )
        for pair, prefix in CRYPTO_PAIRS:
            part = daily_trades.filter(F.col("product_id") == pair).select(
                "date",
                F.col("trade_count").alias(f"{prefix}_trade_count"),
                F.col("volume_base").alias(f"{prefix}_volume_base"),
                F.col("volume_usd").alias(f"{prefix}_volume_usd"),
                F.col("vwap").alias(f"{prefix}_vwap"),
                F.col("buy_init_vol").alias(f"{prefix}_buy_init_vol"),
                F.col("sell_init_vol").alias(f"{prefix}_sell_init_vol"),
            )
            view = view.join(part, on="date", how="left")

    return view.withColumn("row_key", F.date_format(F.col("date"), "yyyyMMdd"))


def _compute_corr_for_freq(crypto_daily, market_df, frequency, windows, periods_per_year):
    joined = crypto_daily.select(
        "date", "product_id", F.col("close").alias("c_close")
    ).join(
        market_df.select("date", "symbol", F.col("close").alias("m_close")),
        on="date",
        how="inner",
    )

    w_ord = Window.partitionBy("product_id", "symbol").orderBy("date")
    prev_c = F.lag("c_close").over(w_ord)
    prev_m = F.lag("m_close").over(w_ord)

    returns = (
        joined.withColumn("c_ret", (F.col("c_close") - prev_c) / prev_c)
        .withColumn("m_ret", (F.col("m_close") - prev_m) / prev_m)
        .withColumn(
            "_paired",
            (F.col("c_ret").isNotNull() & F.col("m_ret").isNotNull()).cast("int"),
        )
    )

    ann_factor = F.lit(math.sqrt(float(periods_per_year)))
    frames = []
    for label, n in windows:
        w_win = w_ord.rowsBetween(-(n - 1), 0)
        c_vol = F.stddev_samp("c_ret").over(w_win) * ann_factor
        m_vol = F.stddev_samp("m_ret").over(w_win) * ann_factor
        corr_val = F.corr("c_ret", "m_ret").over(w_win)
        obs = F.sum("_paired").over(w_win)

        frame = (
            returns.select(
                F.concat_ws(
                    "#",
                    F.col("product_id"),
                    F.col("symbol"),
                    F.lit(label),
                    F.date_format(F.col("date"), "yyyyMMdd"),
                ).alias("row_key"),
                F.lit(frequency).alias("frequency"),
                F.lit(n).alias("window_size"),
                corr_val.alias("pearson_corr"),
                c_vol.alias("crypto_vol_ann"),
                m_vol.alias("asset_vol_ann"),
                F.when(m_vol > 0, c_vol / m_vol).alias("vol_ratio"),
                F.col("c_ret").alias("crypto_return"),
                F.col("m_ret").alias("asset_return"),
                obs.alias("obs_count"),
            )
            .filter(F.col("obs_count") == n)
            .filter(F.col("pearson_corr").isNotNull() & ~F.isnan(F.col("pearson_corr")))
        )
        frames.append(frame)

    result = frames[0]
    for f in frames[1:]:
        result = result.unionByName(f)
    return result


def build_correlations(crypto_daily, market_weekly, market_daily):
    if crypto_daily is None:
        return None
    parts = []
    if market_weekly is not None:
        parts.append(
            _compute_corr_for_freq(crypto_daily, market_weekly, "weekly", WEEKLY_WINDOWS, 52)
        )
    if market_daily is not None:
        parts.append(
            _compute_corr_for_freq(crypto_daily, market_daily, "daily", DAILY_WINDOWS, 252)
        )
    if not parts:
        return None
    result = parts[0]
    for p in parts[1:]:
        result = result.unionByName(p)
    return result


def build_hourly_stats(trades):
    if trades is None:
        return None

    ord_key = F.struct("time", "sequence", "trade_id")
    hourly = trades.withColumn("hour_ts", F.date_trunc("hour", "time")).groupBy(
        "product_id", "hour_ts"
    ).agg(
        F.count("*").alias("trade_count"),
        F.sum("size").alias("volume_base"),
        F.sum(F.col("price") * F.col("size")).alias("volume_usd"),
        F.when(
            F.sum("size") > 0,
            F.sum(F.col("price") * F.col("size")) / F.sum("size"),
        ).alias("vwap"),
        F.min_by("price", ord_key).alias("open"),
        F.max("price").alias("high"),
        F.min("price").alias("low"),
        F.max_by("price", ord_key).alias("close"),
        F.stddev_samp("price").alias("price_std"),
        # Coinbase matches: side='sell' -> resting sell hit by a buyer (buyer-initiated)
        F.sum(F.when(F.col("side") == "sell", 1).otherwise(0)).alias("buy_init_count"),
        F.sum(F.when(F.col("side") == "buy", 1).otherwise(0)).alias("sell_init_count"),
        F.sum(F.when(F.col("side") == "sell", F.col("size")).otherwise(F.lit(0.0))).alias(
            "buy_init_vol"
        ),
        F.sum(F.when(F.col("side") == "buy", F.col("size")).otherwise(F.lit(0.0))).alias(
            "sell_init_vol"
        ),
    )

    return hourly.withColumn(
        "buy_init_ratio",
        F.when(F.col("volume_base") > 0, F.col("buy_init_vol") / F.col("volume_base")),
    ).withColumn(
        "row_key",
        F.concat_ws("#", F.col("product_id"), F.date_format(F.col("hour_ts"), "yyyyMMddHH")),
    )


def daily_view_family_map():
    mapping = {
        "market_source": "market:source",
        "is_trading_day": "market:is_trading_day",
        "fed_rate": "macro:fed_rate",
        "fed_rate_change": "macro:fed_rate_change",
        "is_rate_change_day": "macro:is_rate_change_day",
    }
    for _, prefix in CRYPTO_PAIRS:
        for col in ("open", "high", "low", "close", "volume", "return", "vol_30d"):
            mapping[f"{prefix}_{col}"] = f"crypto:{prefix}_{col}"
        for col in (
            "trade_count",
            "volume_base",
            "volume_usd",
            "vwap",
            "buy_init_vol",
            "sell_init_vol",
        ):
            mapping[f"{prefix}_{col}"] = f"trades:{prefix}_{col}"
    for _, prefix in MARKET_SYMBOLS:
        for col in ("close", "return", "vol_30d"):
            mapping[f"{prefix}_{col}"] = f"market:{prefix}_{col}"
    return mapping


CORRELATIONS_FAMILY_MAP = {
    col: f"stats:{col}"
    for col in (
        "frequency",
        "window_size",
        "pearson_corr",
        "crypto_vol_ann",
        "asset_vol_ann",
        "vol_ratio",
        "crypto_return",
        "asset_return",
        "obs_count",
    )
}

HOURLY_STATS_FAMILY_MAP = {
    col: f"stats:{col}"
    for col in (
        "trade_count",
        "volume_base",
        "volume_usd",
        "vwap",
        "open",
        "high",
        "low",
        "close",
        "price_std",
        "buy_init_count",
        "sell_init_count",
        "buy_init_vol",
        "sell_init_vol",
        "buy_init_ratio",
    )
}


def main():
    spark = (
        SparkSession.builder.appName("build_views")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    try:
        crypto_daily = read_parquet_or_none(spark, "crypto_daily")
        market_weekly = read_parquet_or_none(spark, "market_weekly")
        market_daily = read_parquet_or_none(spark, "market_daily")
        fed_rate = read_parquet_or_none(spark, "fed_rate")
        trades = read_parquet_or_none(spark, "trades")

        daily_view = build_daily_view(
            spark, crypto_daily, market_weekly, market_daily, fed_rate, trades
        )
        write_df_to_hbase(daily_view, "daily_view", "row_key", daily_view_family_map())

        correlations = build_correlations(crypto_daily, market_weekly, market_daily)
        write_df_to_hbase(correlations, "correlations", "row_key", CORRELATIONS_FAMILY_MAP)

        hourly_stats = build_hourly_stats(trades)
        write_df_to_hbase(hourly_stats, "hourly_stats", "row_key", HOURLY_STATS_FAMILY_MAP)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()