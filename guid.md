# KMeans Anomaly Detection — Training & Deployment Guide

This guide documents where the training dataset comes from, how features and clusters are built, how the anomaly threshold works, and how to train the model either in **Google Colab** or directly on the **server**.

---

## 1. Dataset Source & Schema

The KMeans model is trained on real **1-minute OHLCV candlesticks** (`klines`) fetched from the public **Binance REST API**:

- **Primary / fallback endpoints:**
  - `https://data-api.binance.vision/api/v3/klines`
  - `https://api.binance.com/api/v3/klines`
  - `https://api.binance.us/api/v3/klines`
- **Symbols:** `BTCUSDT`, `ETHUSDT`, `BNBUSDT`, `SOLUSDT`
- **Timeframe (`interval`):** `1m` (1-minute candles)
- **Local CSV path (when trained on server):** [`data/historical/binance_klines_1m.csv`](data/historical/binance_klines_1m.csv)
- **Columns:** `symbol, minute, open, high, low, close, volume`

> **Alternative inputs supported by [`spark/train_kmeans.py`](spark/train_kmeans.py):**
> You can also train from any local CSV/Parquet file (`--data_path ...`) or directly from the Silver Hudi table (`data/silver`) once enough 1-minute history has accumulated.

For the saved 48-hour Binance dataset (`2026-12-17`):
- `2,881` candles per symbol = **11,524 raw rows**
- After rolling window warm-up and null filtering: **10,618 valid feature rows**

---

## 2. Feature Engineering

Both offline training ([`spark/train_kmeans.py`](spark/train_kmeans.py) / [`notebooks/train_kmeans_colab.ipynb`](notebooks/train_kmeans_colab.ipynb)) and real-time scoring ([`spark/gold_job.py`](spark/gold_job.py)) use the same 3 features computed per symbol over a **5-period rolling window** (`VOLATILITY_WINDOW = 5` / `ROLLING_PERIODS = 5`):

1. **`return`** — 1-period relative price change:
   $$\text{return}_t = \frac{\text{close}_t - \text{close}_{t-1}}{\text{close}_{t-1}}$$
2. **`volatility`** — sample standard deviation of `return` over the last 5 periods.
3. **`volume_ratio`** — current volume divided by the 5-period rolling average volume:
   $$\text{volume\_ratio}_t = \frac{\text{volume}_t}{\text{avg}(\text{volume}_{t-4 \dots t})}$$

Rows with `null` or `NaN` values (such as the first few rows of each symbol) are dropped during training, and sanitized to neutral defaults (`return = 0.0`, `volatility = 0.0`, `volume_ratio = 1.0`) in streaming so `VectorAssembler` never crashes.

---

## 3. Spark MLlib Pipeline & Version Compatibility

The server runs **`apache/spark:3.4.1`** (`pyspark==3.4.1`), so training **must** use **PySpark 3.4.1** to ensure `PipelineModel.load()` works without serialization issues.

The Spark ML pipeline has 3 stages:
1. **`VectorAssembler`**: combines `["return", "volatility", "volume_ratio"]` into `raw_features`.
2. **`StandardScaler(withMean=True, withStd=True)`**: standardizes each feature to mean `0` and standard deviation `1`. This prevents `volume_ratio` (~`1.0`) from dominating `return` and `volatility` (~`0.001`).
   - Observed global scaler mean (48h dataset): `[0.000012, 0.000845, 1.010714]`
   - Observed global scaler std (48h dataset): `[0.001012, 0.000563, 1.131079]`
3. **`KMeans(k=5, seed=42)`**: clusters normal market behavior into 5 regimes.

---

## 4. Anomaly Threshold (`99th` Percentile)

After fitting the pipeline:
1. Each training row is assigned to its nearest cluster (`0..4`).
2. We compute the **Euclidean distance** in standardized (`features`) space between each row and its assigned centroid.
3. All distances are sorted, and the **99th percentile** (`0.99`) is saved in [`models/kmeans_model/threshold.json`](models/kmeans_model/threshold.json).
   - For the 48h Binance model: **`threshold = 3.286511`**, **Silhouette score = `0.4214`**.
4. In real-time streaming ([`spark/gold_job.py`](spark/gold_job.py)), any window whose distance to its nearest centroid exceeds `threshold` is marked `is_anomaly = true` and written to `data/gold/alerts`.

---

## 5. Cluster Interpretation (Production `k=5` vs. Unit Test `k=3`)

- **Why the unit test shows 3 clusters:** [`tests/test_part3_processing.py`](tests/test_part3_processing.py) trains a temporary `k=3` model on 50 synthetic rows inside `/tmp/` just to verify the pipeline end-to-end and deletes it immediately.
- **Production model (`k=5` in `models/kmeans_model`):**

| Cluster | Training points | Mean `return` | Mean `volatility` | Mean `volume_ratio` | Market regime |
|---|---:|---:|---:|---:|---|
| **0** | 5,358 (50.5%) | `-0.018%` | `0.000558` | `0.53x` | **Quiet consolidation** — lowest volatility and low volume |
| **4** | 2,459 (23.2%) | `+0.071%` | `0.001043` | `0.76x` | **Mild uptrend** — steady positive drift, moderate volatility |
| **3** | 1,371 (12.9%) | `-0.005%` | `0.000657` | `3.26x` | **High-volume absorption** — >3x volume spike with flat price |
| **1** | 1,131 (10.7%) | `-0.132%` | `0.001616` | `0.94x` | **Sharp pullback** — negative return and elevated volatility |
| **2** | 299 (2.8%) | `+0.278%` | `0.002296` | `1.71x` | **High-volatility breakout** — strong upward move + high volatility & volume |

---

## 6. Option A — Train in Google Colab & Upload to Server (Recommended for Low-RAM Servers)

1. Open [`notebooks/train_kmeans_colab.ipynb`](notebooks/train_kmeans_colab.ipynb) in Google Colab.
2. Adjust `HOURS` (e.g., `48`, `72`, or `168`) or `K` if desired, then click **Runtime → Run all**.
3. The notebook installs Java 17 + `pyspark==3.4.1`, downloads Binance 1m klines, trains the model, saves `threshold.json`, packages everything into `kmeans_model.tar.gz`, and downloads it to your computer.
4. Upload the archive to this server:
   ```bash
   scp kmeans_model.tar.gz ubuntu@<SERVER_IP>:/home/ubuntu/Real-Time-Crypto-Market-Analysis/models/
   ```
5. Extract it on the server:
   ```bash
   cd /home/ubuntu/Real-Time-Crypto-Market-Analysis/models
   rm -rf kmeans_model
   tar -xzf kmeans_model.tar.gz
   cat kmeans_model/threshold.json
   ```

---

## 7. Option B — Train Directly on the Server

Run inside the `spark` container (preferably while streaming Spark jobs are stopped so RAM stays free):

```bash
docker exec spark /opt/spark/bin/spark-submit \
  --driver-memory 512m \
  /opt/spark/work-dir/spark/train_kmeans.py --fetch-binance --hours 48 --k 5
```

Or train on an existing CSV/Parquet file or the Silver Hudi table:

```bash
docker exec spark /opt/spark/bin/spark-submit \
  --driver-memory 512m \
  /opt/spark/work-dir/spark/train_kmeans.py --data_path /opt/spark/work-dir/data/silver --k 5
```

---

## 8. Running Streaming Processing & Spark SQL Safely (3.8 GB RAM Server)

Each Spark job allocates ~460–900 MB RAM. On a 3.8 GB RAM host, avoid running `bronze_job.py`, `silver_job.py`, `gold_job.py`, and `airflow` all at the same time:

1. **Start `gold_job.py`** (reads Kafka `prix` directly, updates `data/gold` and `data/gold/alerts`):
   ```bash
   docker exec -d spark /opt/spark/bin/spark-submit \
     --driver-memory 460m \
     --packages org.apache.hudi:hudi-spark3.4-bundle_2.12:0.14.1,org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0 \
     /opt/spark/work-dir/spark/gold_job.py
   ```
2. **Run the 4 Spark SQL queries** ([`spark/queries.sql`](spark/queries.sql)) and export [`data/reports/sql_analytics_latest.json`](data/reports/sql_analytics_latest.json):
   ```bash
   docker exec spark /opt/spark/bin/spark-submit \
     --driver-memory 460m \
     --packages org.apache.hudi:hudi-spark3.4-bundle_2.12:0.14.1 \
     /opt/spark/work-dir/spark/run_queries.py
   ```

