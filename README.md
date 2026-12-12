# NASA EONET & NASA POWER Real-Time Environmental Hazard Lakehouse

[![Spark](https://img.shields.io/badge/Apache%20Spark-3.5.3%20(YARN)-E25A1C?logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![Kafka](https://img.shields.io/badge/Apache%20Kafka-4.0.0%20(KRaft)-231F20?logo=apachekafka&logoColor=white)](https://kafka.apache.org/)
[![Hadoop](https://img.shields.io/badge/Apache%20Hadoop-HDFS%20RF%3D2-66CCFF?logo=apachehadoop&logoColor=black)](https://hadoop.apache.org/)
[![TimescaleDB](https://img.shields.io/badge/TimescaleDB-PostgreSQL%2016-FDB515?logo=postgresql&logoColor=black)](https://www.timescale.com/)
[![Grafana](https://img.shields.io/badge/Grafana-OSS%20Dashboards-F46800?logo=grafana&logoColor=white)](https://grafana.com/)

End-to-end **Big Data Lakehouse Architecture** that ingests live global natural hazard events from **NASA EONET v3**, enriches them with meteorological analysis variables from **NASA POWER**, persists multi-zone Parquet datasets in **HDFS**, trains distributed survival-duration and severity models on **Spark on YARN** (**Spark MLlib GBT** vs. **SparkXGBoost**), and serves real-time predictions into **TimescaleDB** and **Grafana OSS**.

---

## 1. Architecture & Two-Speed Data Flow

![NASA EONET & NASA POWER Lakehouse Architecture](docs/Eonet_Architecture.png)

```text
[NASA EONET v3 API] + [NASA POWER API]
          │
          ▼  (systemd: eonet-producer.service | JSON keyed by event_id | UTC)
  [Apache Kafka 4.0.0 KRaft]  ── topic: nasa-eonet-raw (4 partitions, RF=1, 7d retention)
          │
          ├───────────────────────────────────────────────────────────┐
          ▼ (Speed Path 1: eonet-ingest-raw)                          ▼ (Speed Path 2: eonet-stream)
  [Spark Structured Streaming]                                [Spark Structured Streaming]
   • 5-min micro-batch trigger                                 • Event-time watermark (15 min)
   • HDFS Checkpoint: /checkpoints/raw_eonet                   • HDFS Checkpoint: /checkpoints/scoring
          │                                                    • Loads Champion & Shadow models from HDFS
          ▼                                                    • Atomic cross-day DELETE+INSERT (foreachBatch)
  [HDFS Raw Zone (Bronze)]                                            │
   /datalake/raw/eonet/ingestion_date=YYYY-MM-DD/                     ▼
          │                                                   [TimescaleDB (worker:5432 / eonet_db)]
          ▼ (Daily Spark Batch Compaction)                     • eonet_events_stream (ground truth)
  [HDFS Cleaned Zone (Silver)]                                 • eonet_predictions (initial forecasts)
   /datalake/cleaned/eonet/                                    • eonet_prediction_history (rolling RMSE)
          │                                                    • eonet_model_registry & lifecycle_events
          ▼ (Feature Engineering Batch Job)                           │
  [HDFS Curated Zone (Gold)]                                          ▼
   /datalake/curated/eonet_features/                          [Grafana OSS (worker:3000)]
          │                                                    • 01 Domain Hazards Map
          ▼ (Distributed Training on YARN)                     • 02 Pipeline Health & Reconciliation
  [Spark MLlib GBT & SparkXGBoost]                             • 03 Model Quality & Stream Evaluation
   • CrossValidator (3 folds, parallelism=4)                   • 04 Cluster Resources (Prometheus)
   • Saved to /models/eonet/{v1_baseline,v2_gbt,v3_xgboost}
```

---

## 2. Cluster Topology & Pinned Software Versions

### 2.1 Pinned Software Stack
* **OS & Networking:** Ubuntu Server 22.04 LTS (`chrony` NTP enabled, hostname-only resolution via `/etc/hosts`)
* **Java Runtime:** OpenJDK `17.0.x` (`JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64`)
* **Apache Hadoop:** `3.3.6` (HDFS NameNode/DataNode + YARN ResourceManager/NodeManager, `dfs.replication=2`)
* **Apache Spark:** `3.5.3` (Scala `2.12`, `spark-sql-kafka-0-10_2.12:3.5.3`, `postgresql:42.7.3`)
* **Apache Kafka:** `4.0.0` (KRaft mode — ZooKeeper-free)
* **Database:** PostgreSQL `16` + TimescaleDB `2.17+`
* **Observability:** Prometheus `2.54+`, `node_exporter` `1.8+`, Grafana OSS `11.x`
* **Python Environment:** Python `3.10+` (`kafka-python`, `requests`, `pyspark==3.5.3`, `xgboost`, `psycopg2-binary`, `numpy`, `pandas`)

### 2.2 Cluster Node Allocation (2-VM Individual Layout)

| Hostname | Private IP | Role | Services & Ports |
| :--- | :--- | :--- | :--- |
| **`master`** | `192.168.56.30` | Control Plane, Ingestion & Compute | HDFS NameNode (`9000`, `9870`), YARN ResourceManager (`8032`, `8088`), HDFS DataNode (`9866`), YARN NodeManager (`8042`), Kafka 4.0.0 KRaft Broker+Controller (`9092`, `9093`), `eonet-producer.service`, `node_exporter` (`9100`) |
| **`worker`** | `192.168.56.31` | Distributed Storage, Compute, DB & BI | HDFS DataNode (`9866`, `9864`), YARN NodeManager (`8042`), PostgreSQL 16 + TimescaleDB (`5432`), Prometheus (`9090`), Grafana OSS (`3000`), `node_exporter` (`9100`) |

---

## 3. Repository Structure

```text
Bigdata-NASA-Eonet-Pipeline/
├── batch/
│   ├── clean_compact.py             # Daily deduplication & small-file Parquet compaction (Silver)
│   └── build_features.py            # Feature engineering for ML training & scoring (Gold)
├── configs/
│   ├── dashboards/                  # Provisioned Grafana OSS JSON definitions (01 to 04)
│   └── prometheus/                  # prometheus.yml scrape targets (master & worker)
├── docs/
│   └── architecture.png             # End-to-end Lakehouse architecture diagram
├── ml/
│   ├── train_and_benchmark.py       # Distributed YARN training (v1, v2 GBT, v3 XGBoost)
│   ├── scaling_benchmark.py         # YARN 1 vs. 2 vs. 4 executor scaling benchmark
│   ├── backfill_error_history.py    # Ground-truth duration & error backfill job
│   └── promote_model.py             # Champion / Shadow model registry promotion CLI
├── producer/
│   ├── nasa_client.py               # NASA EONET v3 + NASA POWER API client
│   ├── kafka_producer.py            # Live Kafka event producer
│   └── back_fill_history.py         # 5-year historical archive loader (< 2026-11-27)
├── sql/
│   ├── init_timescaledb.sql         # Hypertables, unique indexes, registry & audit tables
│   └── cleanup_duplicate_events.sql # Cross-chunk event_id deduplication maintenance script
├── streaming/
│   ├── ingest_raw.py                # Kafka -> HDFS Raw Parquet sink (5m trigger)
│   └── eonet_stream.py              # Watermarked streaming inference + TimescaleDB upsert
├── systemd/                         # systemd service & wrapper scripts (producer, ingest, stream)
├── .env.example                     # Environment variable template (never commit .env)
└── README.md                        # Complete architecture guide & operational runbook
```

---

## 4. Operational Runbook (Start-to-Finish Reproduction)

### Step 0: Prerequisites & Environment Variables (No Secrets in Git)
Verify `/etc/hosts` resolves `master` and `worker` on both VMs and configure `.env` locally on `master`:
```bash
cat << 'ENVEOF' > ~/Bigdata-NASA-Eonet-Pipeline/.env
NASA_API_KEY="YOUR_NASA_API_KEY"
KAFKA_BOOTSTRAP_SERVERS="master:9092"
KAFKA_TOPIC="nasa-eonet-raw"
HDFS_NAMENODE="hdfs://master:9000"
PG_HOST="worker"
PG_PORT="5432"
PG_DB="eonet_db"
PG_USER="eonet_user"
PG_PASSWORD="eonet_pass"
GRAFANA_PASS="YOUR_GRAFANA_ADMIN_PASSWORD"
ENVEOF
chmod 600 ~/Bigdata-NASA-Eonet-Pipeline/.env
```

### Step 1: Start HDFS & YARN Distributed Cluster (on `master`)
```bash
start-dfs.sh
start-yarn.sh

# Verify both DataNodes (master & worker) and both NodeManagers are live
hdfs dfsadmin -report | grep -E "Name:|Live datanodes"
yarn node -list
```

### Step 2: Start Kafka 4.0.0 KRaft & Verify Topic (on `master`)
```bash
sudo systemctl start kafka
sudo systemctl status kafka --no-pager

# Verify topic partitions (4), replication factor (1), and retention (7 days = 604800000 ms)
/opt/kafka/bin/kafka-topics.sh --describe \
  --topic nasa-eonet-raw \
  --bootstrap-server master:9092
```

### Step 3: Verify TimescaleDB Hypertables & Observability Stack (on `worker`)
```bash
# Check PostgreSQL / TimescaleDB, Prometheus, and Grafana services
ssh worker "sudo systemctl is-active postgresql prometheus grafana-server"

# Confirm hypertable row counts
PGPASSWORD=eonet_pass psql -h worker -U eonet_user -d eonet_db -c "
SELECT 'eonet_events_stream' AS tbl, COUNT(*) FROM eonet_events_stream
UNION ALL SELECT 'eonet_predictions', COUNT(*) FROM eonet_predictions
UNION ALL SELECT 'eonet_prediction_history', COUNT(*) FROM eonet_prediction_history;"
```

### Step 4: Start the Live Producer & Structured Streaming Pipelines (on `master`)
```bash
# 1. Start live NASA EONET + POWER producer
sudo systemctl restart eonet-producer.service
sudo journalctl -u eonet-producer.service -n 20 --no-pager

# 2. Start HDFS Raw Parquet ingestion stream (5-min trigger, checkpointed)
sudo systemctl restart eonet-ingest-raw.service

# 3. Start real-time Champion/Shadow scoring & TimescaleDB sink
sudo systemctl restart eonet-stream.service

# Verify both Spark applications are RUNNING on YARN
yarn application -list -appStates RUNNING
```

### Step 5: Run Daily Batch Compaction, Gold Feature Build & Distributed ML Training
```bash
cd ~/Bigdata-NASA-Eonet-Pipeline
source venv/bin/activate

# 1. Compact Raw Parquet into deduplicated Silver Parquet
spark-submit --master yarn --deploy-mode client batch/clean_compact.py

# 2. Build Gold ML feature matrices
spark-submit --master yarn --deploy-mode client batch/build_features.py

# 3. Train & evaluate v1_baseline, v2_gbt (MLlib), and v3_xgboost (Champion) on YARN (2 executors)
spark-submit --master yarn --deploy-mode client \
  --num-executors 2 --executor-cores 2 --executor-memory 2G \
  ml/train_and_benchmark.py
```

### Step 6: Access Web UIs & Grafana Dashboards
* **HDFS NameNode UI:** `http://master:9870`
* **YARN ResourceManager UI:** `http://master:8088`
* **Prometheus UI:** `http://worker:9090`
* **Grafana OSS Dashboards:** `http://worker:3000` (`admin` / `$GRAFANA_PASS`)
  * `01 - Domain Hazards Map`: `http://worker:3000/d/eonet-domain-map-v1`
  * `02 - Pipeline Health & Reconciliation`: `http://worker:3000/d/eonet-pipeline-health-v1`
  * `03 - Model Quality & Stream Evaluation`: `http://worker:3000/d/eonet-ml-quality-v1`
  * `04 - Cluster Resources`: `http://worker:3000/d/eonet-cluster-resources-v1`

---

## 5. Distributed ML Benchmark & YARN Scaling Results

### 5.1 Model Progression (`v1` -> `v2` -> `v3`)
* **`v1_baseline` (Heuristic):** Category-stratified historical median duration.
* **`v2_gbt` (Shadow — Spark MLlib):** `GBTRegressor` tuned with `CrossValidator` (`3 folds`, `parallelism=4`) — **50.2% RMSE reduction** vs. baseline.
* **`v3_xgboost` (Champion — Lecture 6 Tool):** `SparkXGBRegressor` tuned on YARN — **75.9% RMSE reduction** vs. baseline and **51.7% gain** over `v2_gbt`.

### 5.2 YARN Executor Scaling Experiment (`1` vs. `2` vs. `4` Executors)

| Executors | Pure Model Fit Time | Total Job Duration | Architectural Behavior |
| :--- | :--- | :--- | :--- |
| **1 Executor** | `85.0s` (1.4 min) | `138.0s` (2.3 min) | Single-JVM execution; zero network shuffle, CPU-bound. |
| **2 Executors** | **`75.8s` (1.3 min)** | **`131.0s` (2.2 min)** | **Optimal sweet spot (12.0% faster fit):** 1 executor per physical VM (`master` + `worker`). |
| **4 Executors** | `85.9s` (1.4 min) | `144.0s` (2.4 min) | **Overhead rebound (+13%):** Sequential tree construction on ~10.9k rows suffers from inter-node RPC histogram sync overhead. |

---

## 6. Fault-Tolerance & Recovery Runbook (Live Demo Procedure)

To prove **zero data loss** and **zero duplicate records** during a streaming outage:

```bash
# 1. Record baseline row count in TimescaleDB
PGPASSWORD=eonet_pass psql -h worker -U eonet_user -d eonet_db -c \
  "SELECT COUNT(*) AS before_stop FROM eonet_events_stream;"

# 2. Stop the Structured Streaming scoring service while the producer keeps running
sudo systemctl stop eonet-stream.service
sleep 45

# 3. Verify Kafka partition high-water marks advance while consumer is stopped
/opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server master:9092 \
  --topic nasa-eonet-raw

# 4. Restart eonet-stream.service — Spark recovers from hdfs:///checkpoints/scoring
sudo systemctl start eonet-stream.service
sleep 30
hdfs dfs -ls /checkpoints/scoring/offsets/ | tail -n 5

# 5. Verify catch-up and zero duplicate keys in TimescaleDB
PGPASSWORD=eonet_pass psql -h worker -U eonet_user -d eonet_db -c "
SELECT
  COUNT(*) AS after_recovery,
  COUNT(*) - COUNT(DISTINCT event_id) AS duplicate_keys
FROM eonet_events_stream;"
```

---

## 7. Contribution Statement

* **Track:** Individual Track (1 Student — 2-VM Cluster: `master` and `worker`).
* **Author:** **Lareinne KOUONANG** — Full architecture design, Linux/YARN/HDFS/Kafka 4.0 KRaft cluster provisioning, Python NASA EONET/POWER ingestion producer, Spark Structured Streaming pipelines, Spark batch Silver/Gold ETL, distributed Spark MLlib & SparkXGBoost training and scaling benchmarks, TimescaleDB hypertable modeling, Prometheus/Grafana OSS dashboards, and operational runbook.
