# 🏗️ Medallion Lakehouse — End-to-End Data Platform

[![Python](https://img.shields.io/badge/Python-3.11-blue?logo=python)](https://python.org)
[![Apache Spark](https://img.shields.io/badge/Apache%20Spark-3.5-orange?logo=apachespark)](https://spark.apache.org)
[![Apache Iceberg](https://img.shields.io/badge/Apache%20Iceberg-1.5-brightgreen)](https://iceberg.apache.org)
[![dbt](https://img.shields.io/badge/dbt-1.8-red?logo=dbt)](https://getdbt.com)
[![Airflow](https://img.shields.io/badge/Airflow-2.9-017CEE?logo=apacheairflow)](https://airflow.apache.org)
[![Great Expectations](https://img.shields.io/badge/Great%20Expectations-0.18-ff69b4)](https://greatexpectations.io)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

A production-grade, end-to-end data lakehouse built on the **medallion architecture** (Bronze → Silver → Gold), demonstrating senior-level data engineering patterns including open table formats, transformation-as-code, declarative orchestration, and automated data quality enforcement.

> **Why this project exists:** Most portfolio projects show *tools*. This project demonstrates *decisions* — why Iceberg over Delta, why dbt over raw SQL, how to enforce data contracts at the ingestion boundary, and how to make a pipeline observable from day one.

---

## 📐 Architecture Overview

```
┌─────────────────────────────────────────────────────────────────────┐
│                         DATA SOURCES                                │
│          NYC Taxi (Parquet)  │  Weather API (JSON)                  │
└────────────────┬────────────────────────────┬────────────────────────┘
                 │                            │
                 ▼                            ▼
┌─────────────────────────────────────────────────────────────────────┐
│                     BRONZE LAYER  (Raw Ingestion)                   │
│   PySpark ingestion jobs → Apache Iceberg tables on local/S3        │
│   Schema-on-read, append-only, full history preserved               │
│   Great Expectations: null checks, schema validation, range checks  │
└─────────────────────────────┬───────────────────────────────────────┘
                              │
                              ▼
┌─────────────────────────────────────────────────────────────────────┐
│                     SILVER LAYER  (Cleansed & Conformed)            │
│   dbt models: deduplication, type casting, business rule logic      │
│   Iceberg time-travel for point-in-time recovery                    │
│   dbt tests: uniqueness, not-null, accepted values, relationships   │
└─────────────────────────────┬───────────────────────────────────────┘
                              │
                              ▼
┌─────────────────────────────────────────────────────────────────────┐
│                     GOLD LAYER  (Business-Ready Aggregates)         │
│   dbt models: fact/dimension tables, KPI aggregations               │
│   Optimised for analytical queries (Z-order, partitioning)          │
│   Served to: dashboard / ad-hoc SQL queries                         │
└─────────────────────────────────────────────────────────────────────┘
                              │
                 ┌────────────┴────────────┐
                 ▼                         ▼
        Apache Airflow DAG          Data Quality Report
        (full orchestration)        (GE HTML docs)
```

---

## 🧠 Key Design Decisions

### Why Apache Iceberg over Delta Lake?
Delta Lake is Azure-native and tightly coupled to Databricks. Iceberg is the open, multi-engine standard — readable by Spark, Trino, Flink, and DuckDB without vendor lock-in. For a portfolio project demonstrating portable architecture thinking, Iceberg is the right choice. In production at Expedia, I used Delta Lake; here I demonstrate I can reason across both.

### Why dbt over raw PySpark transformations?
Transformations in Silver and Gold layers are fundamentally SQL-expressible business logic. dbt gives us version-controlled, tested, documented SQL with lineage tracking built in — things you'd otherwise have to build yourself. PySpark is reserved for where it earns its complexity: ingestion, schema enforcement, and performance-sensitive operations at scale.

### Why Great Expectations over ad-hoc asserts?
Ad-hoc data checks don't scale and don't produce auditable reports. GE enforces data contracts at the Bronze boundary — the pipeline fails fast and produces an HTML evidence report, which is exactly what a data quality SLA requires in production.

### Partitioning strategy
Bronze: partitioned by `ingestion_date` (append pattern).
Silver: partitioned by `trip_date` (query pattern for time-range filters).
Gold: Z-ordered on high-cardinality columns used in WHERE clauses.

---

## 🗂️ Project Structure

```
medallion-lakehouse/
│
├── ingestion/                        # Bronze layer — PySpark ingestion jobs
│   ├── ingest_taxi.py                # NYC Taxi parquet → Iceberg Bronze
│   ├── ingest_weather.py             # Weather API JSON → Iceberg Bronze
│   └── schema/
│       ├── taxi_schema.py            # Enforced schema definitions
│       └── weather_schema.py
│
├── quality/                          # Data quality — Great Expectations
│   ├── expectations/
│   │   ├── bronze_taxi_suite.json    # Expectation suite for taxi data
│   │   └── bronze_weather_suite.json
│   ├── checkpoints/
│   │   └── bronze_checkpoint.yml
│   └── run_quality_checks.py         # Entry point for GE validation
│
├── transform/                        # Silver + Gold — dbt project
│   ├── dbt_project.yml
│   ├── profiles.yml.example          # Connection config template
│   ├── models/
│   │   ├── silver/
│   │   │   ├── stg_taxi_trips.sql    # Cleansed, typed taxi records
│   │   │   ├── stg_weather.sql       # Cleansed weather readings
│   │   │   └── schema.yml            # dbt tests: not_null, unique, etc.
│   │   └── gold/
│   │       ├── fct_taxi_trips.sql    # Fact table: one row per trip
│   │       ├── dim_location.sql      # Location dimension
│   │       ├── agg_daily_kpis.sql    # Daily revenue, trip count, avg fare
│   │       └── schema.yml
│   ├── macros/
│   │   └── generate_schema_name.sql  # Custom schema routing macro
│   └── tests/
│       └── assert_positive_fare.sql  # Custom singular test
│
├── orchestration/                    # Airflow DAGs
│   ├── dags/
│   │   └── medallion_pipeline.py     # Full Bronze→Silver→Gold DAG
│   └── plugins/
│       └── spark_submit_operator.py  # Custom operator for local Spark
│
├── warehouse/                        # Iceberg catalog config + DDL
│   ├── catalog_config.py             # Spark session with Iceberg catalog
│   └── ddl/
│       ├── create_bronze_tables.sql
│       ├── create_silver_tables.sql
│       └── create_gold_tables.sql
│
├── docs/
│   ├── architecture.png              # Architecture diagram
│   ├── data_dictionary.md            # Field-level documentation
│   └── design_decisions.md          # ADRs (Architecture Decision Records)
│
├── tests/                            # Unit tests for ingestion logic
│   ├── test_ingest_taxi.py
│   └── test_schema_enforcement.py
│
├── .github/
│   └── workflows/
│       └── ci.yml                    # GitHub Actions: lint + dbt test on PR
│
├── docker-compose.yml                # Airflow + Spark + Iceberg local stack
├── requirements.txt
├── Makefile                          # Common commands (see Setup)
└── README.md
```

---

## 🛠️ Tech Stack

| Layer | Technology | Version | Purpose |
|---|---|---|---|
| Ingestion | PySpark | 3.5 | Distributed ingestion & schema enforcement |
| Table Format | Apache Iceberg | 1.5 | ACID, time-travel, schema evolution |
| Transformation | dbt Core | 1.8 | Modular, tested SQL transformations |
| Orchestration | Apache Airflow | 2.9 | DAG scheduling & dependency management |
| Data Quality | Great Expectations | 0.18 | Contract enforcement & quality reports |
| Catalog | Iceberg REST / Hive | — | Table metadata management |
| Storage | Local FS / S3-compatible | — | Raw and processed data storage |
| CI/CD | GitHub Actions | — | Automated lint, test, dbt compile on PR |
| Language | Python 3.11, SQL | — | Core implementation languages |

---

## ⚡ Setup Instructions

### Prerequisites

- Python 3.11+
- Java 11+ (required for Spark)
- Docker & Docker Compose
- Git

### 1. Clone the repository

```bash
git clone https://github.com/YOUR_USERNAME/medallion-lakehouse.git
cd medallion-lakehouse
```

### 2. Create and activate virtual environment

```bash
python -m venv .venv
source .venv/bin/activate          # macOS/Linux
# .venv\Scripts\activate           # Windows
```

### 3. Install Python dependencies

```bash
pip install -r requirements.txt
```

### 4. Start the local stack (Airflow + Spark + Iceberg)

```bash
docker-compose up -d
```

This starts:
- **Airflow** at `http://localhost:8080` (user: `admin`, pass: `admin`)
- **Spark** standalone cluster at `http://localhost:8090`
- **Iceberg REST catalog** at `http://localhost:8181`

Wait ~60 seconds for all services to be healthy:
```bash
docker-compose ps   # all services should show "healthy"
```

### 5. Initialise the Iceberg catalog and create tables

```bash
make init-catalog
# Runs: python warehouse/catalog_config.py + DDL scripts
```

### 6. Configure dbt

```bash
cp transform/profiles.yml.example transform/profiles.yml
# Edit profiles.yml with your local Spark/Iceberg connection details
cd transform && dbt deps && dbt debug
```

### 7. Run the full pipeline manually (without Airflow)

```bash
# Step 1: Ingest raw data to Bronze
make ingest

# Step 2: Run data quality checks
make quality-check

# Step 3: Run dbt transformations (Silver + Gold)
make transform

# Step 4: View dbt docs
dbt docs generate && dbt docs serve
```

### 8. Run via Airflow DAG

Navigate to `http://localhost:8080`, find `medallion_pipeline` DAG, and trigger it manually. The DAG runs all steps in order with dependency enforcement.

### 9. Run tests

```bash
# Unit tests (ingestion logic)
pytest tests/ -v

# dbt tests (data quality on Silver + Gold)
cd transform && dbt test
```

---

## 📊 Data Sources

### NYC Taxi Trip Data
- **Source:** [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) (public domain)
- **Format:** Parquet, monthly files
- **Volume:** ~3M rows/month, ~500MB/month
- **Key fields:** pickup/dropoff datetime, location IDs, fare amount, trip distance, passenger count

### Weather Data
- **Source:** [Open-Meteo API](https://open-meteo.com/) (free, no key required)
- **Format:** JSON (REST API)
- **Key fields:** hourly temperature, precipitation, wind speed for NYC coordinates

---

## 🔍 Data Quality Checks

Great Expectations enforces the following at the Bronze boundary before any transformation proceeds:

| Check | Column | Rule |
|---|---|---|
| Not null | `pickup_datetime`, `fare_amount` | Required fields |
| Range | `fare_amount` | Between $0 and $500 |
| Range | `passenger_count` | Between 1 and 6 |
| Range | `trip_distance` | Between 0 and 100 miles |
| Accepted values | `payment_type` | In [1, 2, 3, 4, 5, 6] |
| Freshness | `ingestion_date` | Within last 2 days |

Pipeline halts and produces an HTML evidence report if any critical expectation fails.

---

## 📈 Gold Layer KPIs

The `agg_daily_kpis` model produces the following metrics, queryable via any SQL engine pointed at the Iceberg catalog:

- **Daily trip count** by pickup borough
- **Average fare amount** by hour of day
- **Revenue per mile** trend over time
- **Weather correlation:** avg fare vs precipitation level

---

## 🔄 CI/CD Pipeline

On every pull request, GitHub Actions runs:

```
lint (flake8, sqlfluff) → dbt compile → dbt test → pytest
```

No code merges to `main` without passing all checks. See `.github/workflows/ci.yml`.

---

## 🗺️ Roadmap

- [ ] Add streaming ingestion layer (Kafka → Spark Structured Streaming → Bronze)
- [ ] Swap local FS for MinIO (S3-compatible) for closer production parity
- [ ] Add dbt exposures to track dashboard dependencies
- [ ] Integrate data observability alerts (DataDog or Prometheus)
- [ ] Add Terraform config for cloud deployment (AWS S3 + Glue Catalog)

---

## 👤 Author

**Aman Tanwar** — Senior Data Engineer  
[LinkedIn](https://linkedin.com/in/tanwar-aman) · [Email](mailto:tanwaraman105@gmail.com)

---

## 📄 License

MIT License — see [LICENSE](LICENSE) for details.
