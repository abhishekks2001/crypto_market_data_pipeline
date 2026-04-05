# Real-Time Crypto Market Data Pipeline

Production-grade real-time crypto market data pipeline built with **Kafka, PySpark, Airflow, PostgreSQL, Amazon S3 lakehouse, Snowflake, Docker, and automated data quality testing**.

This project simulates how modern data engineering teams build **streaming analytics platforms** for volatile, high-frequency financial datasets.

---

# Problem Statement
Cryptocurrency markets generate highly volatile, high-frequency price updates that require near real-time ingestion, transformation, and analytical serving.

This pipeline was designed to simulate a **production-grade market intelligence platform** that supports:
- trend monitoring
- gainers / losers analysis
- market leadership analytics
- volume anomaly detection
- downstream BI consumption

---

# Architecture Overview
```text
CoinGecko API
   ↓
Kafka Producer
   ↓
Kafka Topic (crypto_market_updates)
   ↓
PySpark Structured Streaming
   ↓
S3 Raw Layer + PostgreSQL Serving Sink
   ↓
Apache Airflow DAG Orchestration
   ↓
S3 Processed / Curated Layers
   ↓
Snowflake Stage → Tables → Analytics → Views
```

---

# 🛠️ Tech Stack
- **Python**
- **Apache Kafka**
- **PySpark Structured Streaming**
- **Amazon S3**
- **Apache Airflow (Dockerized)**
- **Snowflake**
- **Pytest**
- **SQL**
- **Docker**
- **PostgreSQL**
- **GitHub**

---

# 🧠 Data Engineering Concepts Demonstrated
- Real-time streaming ETL
- Kafka-based event ingestion
- PySpark Structured Streaming
- `foreachBatch` sink design
- Medallion lakehouse architecture
- Partitioned parquet storage
- Workflow orchestration with Airflow
- Snowflake ELT analytics
- Automated data quality validation
- Dockerized local infrastructure
- Secure environment variable management

---

# 📂 Project Structure
```text
crypto-market-realtime-pipeline/
│
├── airflow-docker/
│   ├── dags/
│   │   └── crypto_pipeline_dag.py
│   ├── docker-compose.yml
│   └── Dockerfile
│
├── kafka-docker/
│   └── docker-compose-kafka.yml
│
├── producer/
│   └── producer.py
│
├── spark/
│   ├── kafka_stream_consumer.py
│   ├── processed_layer.py
│   └── curated_layer.py
│
├── sql/
│   ├── 01_create_stage.sql
│   ├── 02_create_tables.sql
│   ├── 03_copy_commands.sql
│   └── 04_analytics_views.sql
│
├── tests/
│   ├── test_producer_schema.py
│   ├── test_processed_layer.py
│   ├── test_curated_layer.py
│   └── test_snowflake_quality.sql
│
├── screenshots/
├── requirements.txt
├── .env.example
└── README.md
```

---

# Key Features

## Real-time ingestion
- Pulls live cryptocurrency market data from CoinGecko API
- Streams event records into Kafka topic
- Decouples source ingestion from downstream processing

## Streaming ETL
- JSON schema validation
- timestamp normalization
- null filtering
- derived business metrics
- `price_category` enrichment
- streaming writes using `foreachBatch`

## Lakehouse medallion design

### Raw Layer
Stores immutable streaming history partitioned by ingestion date.

### Processed Layer
Applies cleansing, timestamp normalization, null filtering, and business transformations.

### Curated Layer
Generates analytics-ready datasets:
- `daily_trend`
- `price_change`
- `top_coins`
- `volume_metrics`

## Warehouse analytics
Snowflake tables + SQL views:
- Top Gainers
- Top Losers
- Top Market Coins
- Volume Leaders

## Data quality testing
- schema tests
- Spark transformation tests
- KPI aggregation tests
- Snowflake warehouse checks
- null integrity validation

---

# Scalability Considerations
- Partitioned S3 writes by ingestion date
- Spark shuffle partition tuning
- Kafka decoupled ingestion and processing
- batch sink writes using `foreachBatch`
- warehouse-ready curated datasets for BI workloads
- modular DAG orchestration for task isolation

---

# Project Screenshots

## 🔹 Airflow DAG Success
![Airflow DAG](screenshots/airflow_dag_success.jpg)

## 🔹 S3 Curated Layer
![S3 Curated](screenshots/s3_curated_overview.jpg)

## 🔹 Partitioned Curated Output
![S3 Partition](screenshots/s3_price_change_partition.jpg)

## 🔹 Snowflake Tables + Views
![Snowflake](screenshots/snowflake_table_veiws.jpg)

## 🔹 Pytest Validation
![Pytest](screenshots/python_tests_success.jpg)

---

# Testing Strategy
This project includes **production-style data quality tests** to validate both streaming transformations and warehouse outputs.

## Python tests
```bash
pytest tests/test_producer_schema.py -v
pytest tests/test_processed_layer.py -v
pytest tests/test_curated_layer.py -v
```

## Snowflake validation
```sql
SELECT COUNT(*) FROM CRYPTO_TOP_COINS;
SELECT COUNT(*) FROM CRYPTO_TOP_COINS WHERE coin_id IS NULL;
```

---

# ❄️ Snowflake Analytics Views
Implemented warehouse-ready SQL views:
- `TOP_GAINERS`
- `TOP_LOSERS`
- `TOP_MARKET_COINS`
- `VOLUME_LEADERS`

These views support fast analytical consumption from curated crypto datasets.

---

# 🐳 Why Docker is used
Docker is used to containerize:
- Airflow webserver
- Airflow scheduler
- PostgreSQL metadata DB
- Kafka services
- Zookeeper runtime

This ensures:
- environment consistency
- reproducibility
- easier onboarding
- simplified local deployment
- infra portability

---

# 🚀 How to Run

## 1) Start Kafka
```bash
cd kafka-docker
docker-compose -f docker-compose-kafka.yml up -d
```

## 2) Start Producer
```bash
python producer/producer.py
```

## 3) Start Streaming Consumer
```bash
spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.8,org.postgresql:postgresql:42.7.3,org.apache.hadoop:hadoop-aws:3.3.4 \
  spark/kafka_stream_consumer.py
```

## 4) Start Airflow
```bash
cd airflow-docker
docker-compose up -d
```

## 5) Run Airflow DAG
Trigger `crypto_pipeline` from Airflow UI.

## 6) Validate Snowflake
Run SQL scripts from the `sql/` folder.

---

# 📈 Business Use Case
This pipeline enables:
- real-time crypto market monitoring
- daily trend reporting
- top gainers / losers dashboards
- market cap leadership analytics
- volume spike detection
- warehouse-ready BI reporting

Useful for:
- trading analytics teams
- financial intelligence platforms
- crypto research desks
- business intelligence teams

---

# Future Enhancements
- CI/CD pipeline using GitHub Actions
- dbt transformations for Snowflake
- Great Expectations data quality checks
- real-time dashboard integration
- Delta Lake support
- Kubernetes deployment
- streaming alert system for price anomalies
