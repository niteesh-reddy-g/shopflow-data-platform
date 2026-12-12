# ShopFlow — E-commerce Data Platform

ShopFlow is a batch data engineering project that transforms the Brazilian Olist e-commerce dataset into analytics-ready dimensional data. It uses **PySpark** for distributed transformations, **MinIO** for object storage, **PostgreSQL** for pipeline metadata, and **ClickHouse** as the analytical warehouse.

The pipeline follows a medallion architecture:

```mermaid
flowchart LR
    A["Olist CSV datasets"] --> B["Bronze · MinIO"]
    B --> C["Silver · PySpark / Parquet"]
    C --> D["Gold · Star schema"]
    D --> E["Immutable Gold snapshots · MinIO"]
    E --> F["ClickHouse warehouse"]

    G[("PostgreSQL metadata")] -. "batch, stage and Gold run tracking" .-> B
    G -.-> C
    G -.-> D
    G -.-> F
```

> **Scope:** The current implementation is a batch pipeline. It does not implement streaming ingestion.

## Table of contents

- [Architecture](#architecture)
- [Technology stack](#technology-stack)
- [Data source](#data-source)
- [Data model](#data-model)
- [Reliability and data quality](#reliability-and-data-quality)
- [Repository structure](#repository-structure)
- [Prerequisites](#prerequisites)
- [Configuration](#configuration)
- [Run the pipeline](#run-the-pipeline)
- [Run tests](#run-tests)
- [Inspect Gold snapshots](#inspect-gold-snapshots)
- [Current limitations](#current-limitations)

## Architecture

### 1. Bronze — batch ingestion

`src/ingestion/ingest_olist.py` reads the nine Olist CSV files and uploads each source file to MinIO.

Objects are organized by ingestion batch:

```text
s3://shopflow/
└── bronze/
    └── olist/
        └── batch_id=<UTC timestamp>/
            ├── orders/
            ├── customers/
            ├── order_items/
            ├── order_payments/
            ├── order_reviews/
            ├── products/
            ├── sellers/
            ├── geolocation/
            └── category_translation/
```

For each dataset, ingestion records its row count, source filename, object-storage path, and SHA-256 checksum in PostgreSQL. A batch is recorded as `RUNNING`, then `SUCCESS` or `FAILED`. If ingestion fails, its manifests are rolled back and the failure reason is recorded.

### 2. Silver — typed and validated Parquet

`src/transformation/silver/transform_olist_silver.py` reads the selected Bronze batch using explicit PySpark schemas.

The Silver stage:

- Applies explicit data types to source columns.
- Parses configured timestamp columns with `try_to_timestamp`.
- Checks row counts, null counts, and duplicate primary keys.
- Aggregates geolocation records to one row per ZIP-code prefix.
- Writes each transformed dataset as Parquet under a batch-specific Silver path.

```text
s3a://shopflow/silver/olist/<dataset>/batch_id=<batch_id>/
```

A duplicate primary key causes the Silver stage to fail rather than writing that dataset as valid output.

### 3. Gold — dimensional model and snapshots

The Gold stage builds seven dimensions and three fact tables from the Silver batch.

**Dimensions**

- `dim_customer` — customer attributes with Type 2 slowly changing dimension (SCD2) history.
- `dim_date` — calendar attributes and a `yyyyMMdd` date key.
- `dim_order` — order identifiers, status, and lifecycle timestamps.
- `dim_payment_type` — distinct payment types.
- `dim_product` — product attributes.
- `dim_review` — review identifiers and review text/timestamps.
- `dim_seller` — seller attributes.

**Facts**

- `fact_sales` — one row per order item, with product, seller, customer, order, and date dimension keys plus price, freight, and line-total measures.
- `fact_payments` — one row per order/payment sequence, with payment type, payment value, and installment count.
- `fact_reviews` — one row per review/order, with review score and related dimension keys.

Surrogate keys are deterministic SHA-256 hashes generated from the relevant business-key columns. Customer history is maintained using SCD2 validity intervals: `valid_from` is inclusive and `valid_to` is exclusive. Sales records resolve the customer version valid at the order purchase timestamp.

Each Gold execution writes a complete, run-scoped snapshot:

```text
s3a://shopflow/gold/runs/run_id=<run_id>/<gold_table>/
```

Published snapshots are immutable: publishing to an existing run path fails rather than overwriting it. The previous successful Gold snapshot is used to carry forward customer SCD2 history.

### 4. ClickHouse — analytical warehouse

`src/warehouse/load_clickhouse.py` loads the ten tables from the latest successful Gold snapshot into ClickHouse.

The loader adds the Gold `run_id` to every row, replaces any existing rows for that same run/table, inserts the snapshot data, and compares source and target row counts. This makes a retry for the same snapshot replace that run's prior load instead of duplicating it.

The ClickHouse table definitions are in [`sql/clickhouse/schema.sql`](sql/clickhouse/schema.sql).

## Technology stack

| Area | Technology |
|---|---|
| Language | Python 3.12 |
| Distributed processing | Apache Spark / PySpark 4.2.0 |
| Object storage | MinIO, accessed through S3 APIs and Spark S3A |
| Metadata and run tracking | PostgreSQL 18.6 |
| Analytical warehouse | ClickHouse |
| Data formats | CSV, Parquet |
| Python libraries | boto3, pandas, psycopg, python-dotenv, clickhouse-connect |
| Testing | pytest |

## Data source

The project uses the [Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce).

The ingestion code expects these nine files in `data/olist/` by default:

| Dataset | Source file |
|---|---|
| Orders | `olist_orders_dataset.csv` |
| Customers | `olist_customers_dataset.csv` |
| Order items | `olist_order_items_dataset.csv` |
| Order payments | `olist_order_payments_dataset.csv` |
| Order reviews | `olist_order_reviews_dataset.csv` |
| Products | `olist_products_dataset.csv` |
| Sellers | `olist_sellers_dataset.csv` |
| Geolocation | `olist_geolocation_dataset.csv` |
| Category translation | `product_category_name_translation.csv` |

You can point ingestion to another directory containing the same filenames by setting `OLIST_DATA_DIR`.

## Reliability and data quality

The implementation includes several safeguards:

- **Batch-level lineage:** Each ingestion batch has a UTC timestamp-based `batch_id`; Silver and Gold are pinned to the same successful batch by the transformation orchestrator.
- **Run status and failure details:** PostgreSQL records ingestion, Silver, Gold, and warehouse-load executions with status, timestamps, processed-record counts where available, and error messages.
- **Ingestion manifests:** Per-dataset row counts, source filenames, storage paths, and checksums are recorded for successful batches.
- **Primary-key checks:** Silver checks configured dataset keys; Gold validates dimension keys and fact-table grain.
- **Referential integrity checks:** Gold validates required fact foreign keys against their dimension keys.
- **Null checks:** Gold validates configured non-null fact foreign keys.
- **Publish-after-validation:** Gold builds and validates the complete set of ten tables before publishing the run snapshot.
- **Snapshot immutability:** Gold writes with `errorifexists`, preventing an existing run snapshot from being silently replaced.
- **Warehouse load verification:** ClickHouse row counts are compared with the corresponding Gold snapshot after loading.

PostgreSQL exposes a `pipeline_run_history` view that combines ingestion, Silver, Gold, and warehouse-load execution history into one timeline.

## Repository structure

```text
.
├── data/
│   └── olist/                       # Olist source CSV files
├── infrastructure/
│   └── postgres/init/               # PostgreSQL metadata DDL
├── sql/
│   └── clickhouse/schema.sql        # ClickHouse Gold table DDL
├── src/
│   ├── ingestion/
│   │   └── ingest_olist.py          # CSV → Bronze / MinIO
│   ├── orchestration/
│   │   ├── ingestion.py             # Ingestion entry point
│   │   ├── run_transformations.py   # Silver → Gold orchestration
│   │   └── inspect_gold.py          # Print Gold snapshot schemas
│   ├── transformation/
│   │   ├── common/                  # Database, paths, schemas, Spark setup
│   │   ├── silver/                  # Bronze → Silver transformations
│   │   └── gold/
│   │       ├── dimensions/
│   │       ├── facts/
│   │       ├── common.py
│   │       ├── main.py              # Gold orchestration and publication
│   │       ├── quality.py
│   │       └── snapshot.py
│   └── warehouse/
│       └── load_clickhouse.py       # Gold snapshot → ClickHouse
├── tests/                           # Unit and integration tests
├── docker-compose.yml               # Local service definitions
├── Dockerfile
├── requirements.txt
└── run_pipeline.sh                  # End-to-end pipeline entry point
```

## Prerequisites

- Git
- Docker and Docker Compose
- Python 3.12
- Java 21 (required by the local PySpark setup)
- The Olist CSV files in `data/olist/`, unless `OLIST_DATA_DIR` points elsewhere

## Configuration

### 1. Start the infrastructure

The Compose file defines PostgreSQL, MinIO, Spark, and ClickHouse:

```bash
docker compose up -d postgres minio clickhouse
```

The host ports are:

| Service | Host port | Purpose |
|---|---:|---|
| PostgreSQL | `5433` | Pipeline metadata |
| MinIO API | `9000` | Object storage |
| MinIO Console | `9001` | Object-storage UI |
| ClickHouse HTTP | `8123` | Warehouse HTTP interface |
| ClickHouse native | `9002` | Warehouse native interface |

PostgreSQL's initialization scripts are mounted into the container and run when its data volume is first initialized. If you are reusing an existing PostgreSQL volume, apply any new SQL migration manually.

### 2. Create the MinIO bucket

Create a bucket named `shopflow` in the MinIO console (`http://localhost:9001`) or with an S3-compatible client before running the pipeline.

### 3. Initialize ClickHouse

Apply the warehouse DDL in `sql/clickhouse/schema.sql` to the `shopflow` database before loading Gold data. The Compose service creates the database and credentials; it does not automatically apply this schema file.

### 4. Create a Python environment

```bash
python3.12 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

On Windows, activate the environment with:

```powershell
.venv\Scripts\Activate.ps1
```

Configure Java 21 by setting `JAVA_HOME` to your JDK installation.

### 5. Configure environment variables

Create a `.env` file in the repository root. Do not commit this file or real credentials.

The application reads the following settings:

```dotenv
# MinIO / S3
MINIO_ENDPOINT=http://localhost:9000
MINIO_ACCESS_KEY=<your-minio-access-key>
MINIO_SECRET_KEY=<your-minio-secret-key>
BUCKET=shopflow

# PostgreSQL
PG_HOST=localhost
PG_PORT=5433
PG_DB=shopflow_metadata
PG_USER=<your-postgres-user>
PG_PASSWORD=<your-postgres-password>

# ClickHouse
CH_HOST=localhost
CH_PORT=8123
CH_DATABASE=shopflow
CH_USER=<your-clickhouse-user>
CH_PASSWORD=<your-clickhouse-password>

# Optional
OLIST_DATA_DIR=data/olist
# SPARK_S3A_JARS_DIR=/path/to/cached/hadoop-aws/jars
```

Use values matching your local service configuration. The values shown above are connection examples, not production credentials. The Compose file contains development credentials for its local containers; change them before using the setup beyond local development.

`SPARK_S3A_JARS_DIR` is optional. If set, it should point to a directory containing the cached Hadoop S3A JAR dependencies; otherwise Spark resolves the configured `hadoop-aws` package at startup.

## Run the pipeline

From the repository root, with infrastructure running, the bucket and ClickHouse schema initialized, and `.env` configured:

```bash
source .venv/bin/activate
export JAVA_HOME=/path/to/your/jdk-21
export PYTHONPATH=src
bash run_pipeline.sh
```

The script executes the stages sequentially and stops if a stage fails:

```text
1. Ingestion:       Olist CSV → Bronze / MinIO
2. Transformation:  Bronze → Silver → Gold
3. Warehouse load: Gold snapshot → ClickHouse
```

The transformation orchestrator resolves the latest successful ingestion batch once and passes that `SHOPFLOW_BATCH_ID` to both Silver and Gold so they process the same batch.

## Run tests

With the virtual environment activated and `PYTHONPATH=src` configured:

```bash
pytest tests
```

The Spark tests use a local Spark session and temporary storage. Tests that require PostgreSQL skip when the database is unreachable; configure the `PG_*` environment variables and start PostgreSQL to run those integration tests.

## Inspect Gold snapshots

To print the schemas of all ten tables in a published Gold run:

```bash
PYTHONPATH=src python src/orchestration/inspect_gold.py <run_id>
```

Replace `<run_id>` with a successful Gold run ID recorded in PostgreSQL's `gold_batch_runs` table.

## Current limitations

- The pipeline is batch-oriented; streaming ingestion and processing are not implemented.
- ClickHouse loading currently converts each Spark DataFrame to pandas with `toPandas()` before insertion. This collects each table on the driver and may limit the size of datasets that can be loaded safely.
- The date dimension is generated for the fixed range `2016-01-01` through `2020-12-31`; adjust the range in `src/transformation/gold/dimensions/dim_date.py` if the source data range changes.
- The project is configured for local development. Review credentials, resource limits, deployment, monitoring, and operational controls before using it in a production environment.

---

Built as a hands-on data engineering project to explore batch ingestion, Spark transformations, dimensional modeling, data quality, run lineage, and analytical warehouse loading.
