## Running the Processing and Serving Layer (Spark, Hive, HBase)

This part of the pipeline cleans raw Avro files from HDFS into Parquet, exposes them as external Hive tables, builds the analytical views (`daily_view`, `correlations`, `hourly_stats`), and loads them into HBase via its REST API.

### Prerequisites

- Docker and Docker Compose running, with `.env` configured.
- Project files in place:
  - `hbase/`: `Dockerfile`, `hbase-site.xml`, `entrypoint.sh`, `create_tables.sh` *(keep LF line endings on `*.sh` if editing on Windows)*
  - `hive/`: `create_tables.hql`
  - `spark/`: `batch_to_parquet.py`, `trades_to_parquet.py`, `build_views.py`
- Raw Avro data already ingested by NiFi into HDFS under `/data/raw/`. Verify with:

```bash
docker compose exec namenode hdfs dfs -ls -R /data/raw
```

Expected source folders: `coinbase_trades`, `coinbase_prices`, `alphavantage_market_weekly`, `alphavantage_market_daily`, and `alphavantage_fed_rate`.

---

### 1. Start the containers

```bash
docker compose up -d
```

Wait until `namenode` and `hbase` report `healthy` (check with `docker compose ps`).

> Use `docker compose up -d --build hbase` only if you modify `hbase/Dockerfile`, `hbase-site.xml`, or `hbase/entrypoint.sh`.

---

### 2. Initialize HBase tables (first run only)

Create `daily_view`, `correlations`, and `hourly_stats` (safe to re-run; existing tables are skipped):

```bash
docker compose exec hbase sh /scripts/create_tables.sh
```

> Skip this step on subsequent restarts unless you wiped Docker volumes with `docker compose down -v`.

---

### 3. Convert raw Avro to cleaned Parquet (Spark Stage 1)

Both jobs require the `spark-avro` package matching Spark 3.5.6 (Scala 2.12). The JAR is downloaded once and cached in the `spark-ivy` volume.

```bash
docker compose exec spark /opt/spark/bin/spark-submit --packages org.apache.spark:spark-avro_2.12:3.5.6 /opt/spark-apps/batch_to_parquet.py
```

```bash
docker compose exec spark /opt/spark/bin/spark-submit --packages org.apache.spark:spark-avro_2.12:3.5.6 /opt/spark-apps/trades_to_parquet.py
```

This writes Parquet datasets to `/data/processed/`:
- `crypto_daily`
- `market_weekly`
- `market_daily`
- `fed_rate`
- `trades` (partitioned by `day` and `product_id`)

---

### 4. Register or refresh Hive tables

```bash
docker compose exec hive beeline -u "jdbc:hive2://localhost:10000" -f /opt/hive-scripts/create_tables.hql
```

This creates the `crypto` database and external tables over `/data/processed/` (if missing) and runs `MSCK REPAIR TABLE trades;` to register any new daily partitions.

---

### 5. Build analytical views and load HBase (Spark Stage 2 & 3)

```bash
docker compose exec spark /opt/spark/bin/spark-submit /opt/spark-apps/build_views.py
```

This computes and writes the three serving tables to `http://hbase:8080`:

| HBase table | Row key format | Example |
|---|---|---|
| `daily_view` | `yyyymmdd` | `20261218` |
| `correlations` | `pair#asset#window#yyyymmdd` | `BTC-USD#SPY#26w#20261218` |
| `hourly_stats` | `pair#yyyymmddhh` | `BTC-USD#2026122114` |

*(Correlation windows: weekly `12w`, `26w`, `52w`; daily trading-day `14d`, `30d`.)*

---

### 6. Verify the results

**HDFS processed data:**

```bash
docker compose exec namenode hdfs dfs -ls /data/processed
```

**Hive tables:**

```bash
docker compose exec hive beeline -u "jdbc:hive2://localhost:10000" -e "SHOW TABLES IN crypto;"
```

**HBase REST API (host port `8085`, since NiFi uses `8080`):**

- Windows PowerShell:
  ```powershell
  curl.exe -H "Accept: application/json" http://localhost:8085/daily_view/20261218
  ```
- Bash / macOS / Linux:
  ```bash
  curl -H "Accept: application/json" http://localhost:8085/daily_view/20261218
  ```

**HBase shell sample scan (works in both PowerShell and Bash):**

```bash
"scan 'correlations', {LIMIT => 5}" | docker compose exec -T hbase hbase shell -n
```

**Web UIs:**
- HBase Master UI: <http://localhost:16010>
- HBase REST API: <http://localhost:8085>
- HiveServer2 UI: <http://localhost:10002>
- HDFS NameNode UI: <http://localhost:9870>

---

### Subsequent runs and resets

- **Stop without losing data:** `docker compose down` (all named volumes persist, including HDFS data, Hive metastore, and HBase tables).
- **Start again:** `docker compose up -d`.
- **Refresh data after new ingestion:** run Steps **3**, **4** (only needed if new `trades` days arrived), and **5**.
- **Full clean reset (deletes all data and tables):** `docker compose down -v`, then run from Step **1** (re-importing/triggering NiFi ingestion first).