# Stock Market Data Pipeline

An end-to-end streaming data pipeline that ingests live stock quotes and company profiles from [Finnhub](https://finnhub.io/), streams them through Kafka, lands them in MinIO (S3-compatible object storage), loads them into Snowflake, and transforms them through a bronze → silver → gold dbt layered architecture — all orchestrated by Airflow.

## Architecture

```
Finnhub API
    │  (REST polling: quotes every 10s, profiles hourly)
    ▼
Kafka Producer  ──▶  Kafka topics (stock-data, stock-profile)
                              │
                              ▼
                      Kafka Consumer (batches 50 msgs / 30s)
                              │
                              ▼
                    MinIO (S3-compatible object store)
                    s3://stocks/{quotes|profiles}/year=/month=/day=/hour=/batch_*.json
                              │
                              │  Airflow DAG: minio_to_snowflake_stock_data (*/5 * * * *)
                              ▼
                Snowflake BRONZE (raw VARIANT tables, via internal stage + COPY INTO)
                              │
                              │  Airflow DAG: dbt_stocks_hourly (@hourly)
                              ▼
                Snowflake SILVER (typed, deduped, incremental models + SCD2 snapshot)
                              │
                              ▼
                Snowflake GOLD (marts: OHLC, latest quotes, top movers, volatility)
```

### Components

| Component | Role |
|---|---|
| **Finnhub API** | Source of live stock quotes and company profile data |
| **Kafka** (+ Zookeeper) | Message broker decoupling ingestion from storage |
| **Kafdrop** | Web UI for inspecting Kafka topics |
| **MinIO** | S3-compatible object store; landing zone for raw JSON batches |
| **Airflow** | Orchestrates MinIO → Snowflake loads and dbt transformation runs |
| **Postgres** | Airflow's metadata database |
| **Redis** | Celery broker for Airflow's CeleryExecutor |
| **Snowflake** | Cloud data warehouse — bronze/silver/gold layers |
| **dbt** | SQL transformations: bronze (raw) → silver (cleaned/typed) → gold (marts) |

## Data flow in detail

1. **Producer** (`src/kafka/producers/producer.py`) polls Finnhub for 5 hardcoded symbols (`AAPL, MSFT, GOOGL, AMZN, TSLA`) — quotes every 10s, company profiles every hour — and publishes each as a keyed Kafka message.
2. **Consumer** (`src/kafka/consumers/consumer.py`) subscribes to both topics, buffers messages per topic, and flushes them as newline-delimited JSON to MinIO once a batch hits 50 messages or 30 seconds elapse. Objects are partitioned by `year/month/day/hour`.
3. **DAG: `minio_to_snowflake_stock_data`** (every 5 minutes) lists new files in MinIO, loads them into Snowflake bronze tables (`STOCK_QUOTES_RAW`, `SYMBOL_PROFILE_RAW`) via an internal stage + `COPY INTO`, then moves processed files to a `processed/` prefix.
4. **DAG: `dbt_stocks_hourly`** (hourly) runs the dbt project end to end:
   `dbt deps` → source freshness/tests → **silver** models + tests → `dim_profiles` SCD2 snapshot + test → **gold** models + tests.

### dbt models

**Silver** (`src/dbt_stocks/models/silver/`)
- `stocks_quotes.sql` — incremental model; flattens raw quote JSON into typed columns (price, high/low/open, previous close, timestamps) with a generated surrogate key.
- `stocks_profiles.sql` — deduplicates to one row per symbol, derives `market_cap_tier` (mega/large/mid cap).

**Snapshot**
- `dim_profiles.sql` — SCD2 snapshot over `stocks_profiles`, tracking company metadata changes over time.

**Gold** (`src/dbt_stocks/models/gold/`)
- `mart_hourly_ohlc.sql` — hourly open/high/low/close per symbol.
- `mart_latest_quotes.sql` — current price + company metadata, joined against the SCD2 dimension, with % change today.
- `mart_top_movers.sql` — ranks symbols by hourly % change.
- `mart_volatility.sql` — intraday high-low range % as a volatility proxy.

All layers are backed by dbt tests (schema, source freshness, custom singular tests, and `dbt_utils`/accepted-range/accepted-values checks).

## Prerequisites

- [Docker](https://www.docker.com/) and Docker Compose
- A [Snowflake](https://www.snowflake.com/) account (free trial works) with a database/warehouse you can use
- A free [Finnhub](https://finnhub.io/register) API key
- At least 4GB RAM and 2 CPUs available to Docker (Airflow's own recommendation)

## Setup

### 1. Clone and configure environment files

This project uses three separate `.env` files. Copy each example and fill in real values:

```bash
cp .env.example .env
cp src/airflow/.env.example src/airflow/.env
cp src/kafka/.env.example src/kafka/.env
```

**`.env`** (root — used by MinIO and Airflow UID)
```
MINIO_ACCESS_KEY=<choose a username>
MINIO_SECRET_KEY=<choose a strong password>
MINIO_BUCKET=stocks
AIRFLOW_UID=50000        # run `id -u` on Linux/macOS to get the right value
```

**`src/kafka/.env`** (Kafka producer/consumer)
```
FINNHUB_API_KEY=<your Finnhub API key>
MINIO_ACCESS_KEY=<same as root .env>
MINIO_SECRET_KEY=<same as root .env>
```

**`src/airflow/.env`** (Snowflake connection + MinIO creds used by Airflow)
```
SNOWFLAKE_ACCOUNT=<your account identifier, e.g. ORGNAME-ACCOUNTNAME>
SNOWFLAKE_USER=<your Snowflake username>
SNOWFLAKE_PASSWORD=<your Snowflake password>
SNOWFLAKE_WAREHOUSE=COMPUTE_WH
SNOWFLAKE_DATABASE=STOCKS_PIPELINE
SNOWFLAKE_ROLE=ACCOUNTADMIN
MINIO_ACCESS_KEY=<same as root .env>
MINIO_SECRET_KEY=<same as root .env>
```

> Keep MinIO credentials consistent across all three files — the consumer, MinIO server, and Airflow loader all need to agree on the same access/secret key.

### 2. Create the Snowflake database

In your Snowflake account, create the database referenced above (or point `SNOWFLAKE_DATABASE` at an existing one):

```sql
CREATE DATABASE IF NOT EXISTS STOCKS_PIPELINE;
```

Bronze/silver/gold schemas and tables are created automatically by the Airflow DAG and dbt runs.

### 3. Build and start everything

```bash
docker compose up -d --build
```

This starts Zookeeper, Kafka, Kafdrop, the producer/consumer, MinIO, Postgres, Redis, and the full Airflow stack (apiserver, scheduler, dag-processor, worker, triggerer). The first boot runs `airflow-init`, which creates the metadata DB and a default `airflow`/`airflow` admin user.

### 4. Access the UIs

| Service | URL | Notes |
|---|---|---|
| Airflow | http://localhost:8080 | login `airflow` / `airflow` (default, override via `_AIRFLOW_WWW_USER_USERNAME`/`_PASSWORD`) |
| Kafdrop | http://localhost:9000 | browse Kafka topics/messages |
| MinIO Console | http://localhost:9001 | login with your `MINIO_ACCESS_KEY`/`MINIO_SECRET_KEY` |

### 5. Enable the DAGs

DAGs are paused on creation by default. In the Airflow UI, unpause:
- `minio_to_snowflake_stock_data`
- `dbt_stocks_hourly`

Quotes/profiles should start flowing into Kafka → MinIO immediately (producer/consumer start automatically); the DAGs will pick up new files every 5 minutes and run dbt every hour.

### Optional: Celery monitoring (Flower)

```bash
docker compose --profile flower up -d
```
Then visit http://localhost:5555.

### Optional: Airflow CLI

```bash
docker compose --profile debug run airflow-cli airflow dags list
```

## Running dbt locally (outside Docker)

If you want to iterate on dbt models directly:

```bash
cd src/dbt_stocks
export SNOWFLAKE_ACCOUNT=... SNOWFLAKE_USER=... SNOWFLAKE_PASSWORD=... \
       SNOWFLAKE_ROLE=... SNOWFLAKE_DATABASE=... SNOWFLAKE_WAREHOUSE=...
dbt deps
dbt build
```

`profiles.yml` reads all connection details from environment variables — no local `~/.dbt/profiles.yml` secrets required.

## Stopping / cleaning up

```bash
docker compose down          # stop containers, keep volumes (Postgres data, etc.)
docker compose down -v       # stop and remove volumes too
```

## Project structure

```
.
├── docker-compose.yaml          # full stack definition
├── Dockerfile                   # extends apache/airflow:3.3.0 with project requirements
├── requirements.txt / pyproject.toml
├── src/
│   ├── kafka/
│   │   ├── producers/producer.py   # Finnhub -> Kafka
│   │   └── consumers/consumer.py   # Kafka -> MinIO
│   ├── airflow/
│   │   ├── dags/
│   │   │   ├── minio_to_snowflake.py     # */5 * * * *
│   │   │   └── dbt_stocks_hourly.py      # @hourly
│   │   ├── config/, plugins/
│   │   └── .env.example
│   └── dbt_stocks/
│       ├── models/
│       │   ├── source/   # bronze source definitions
│       │   ├── silver/   # cleaned, typed, deduped
│       │   └── gold/     # marts for consumption
│       ├── snapshots/    # SCD2 dim_profiles
│       └── profiles.yml
└── .env.example
```

## Security notes

- Never commit real `.env` files — only the checked-in `*.env.example` templates contain placeholder values.
- Rotate your Finnhub API key and Snowflake password if they are ever exposed (e.g. accidentally committed or shared).
- The default Airflow admin credentials (`airflow`/`airflow`) and Postgres credentials are fine for local development only — change them before any shared or production deployment.
