# Glossary

**Gold run**: one execution of the Gold stage, recorded in Postgres `gold_batch_runs` with a `run_id`. Its status is `RUNNING`, `SUCCESS` or `FAILED`. Only `SUCCESS` runs are loaded to ClickHouse or used as a previous snapshot.

**Gold snapshot**: the ten Gold tables written by one Gold run under `gold/runs/run_id=<n>/<table>`. Immutable once published; publishing into an existing `run_id` fails.

**Batch run**: one ingestion attempt, recorded in Postgres `batch_runs` by the `batch_run` block in `transformation/common/database.py`. `RUNNING` is committed on entry, then `SUCCESS` (with its manifests) or `FAILED` (manifests discarded). A failed run keeps the exception in `error_message`.

**Previous snapshot**: the Gold snapshot of the latest successful Gold run before the current one. `dim_customer` reads its `dim_customer` table to carry SCD2 history forward. No previous snapshot means an initial build.

**Gold tables**: `dim_customer`, `dim_date`, `dim_order`, `dim_payment_type`, `dim_product`, `dim_review`, `dim_seller`, `fact_payments`, `fact_reviews`, `fact_sales`. The official list is `GOLD_TABLES` in `src/transformation/gold/snapshot.py`.

**Batch**: one ingestion of the Olist CSVs into Bronze, identified by `batch_id` (`%Y%m%dT%H%M%SZ`). A Gold run is built from one batch.

**Stage run**: one Silver transformation or one ClickHouse load, recorded in `pipeline_stage_runs` by the `stage_run` block, with the same `RUNNING` / `SUCCESS` / `FAILED` contract and an `error_message`. The `pipeline_run_history` view lists ingestion, Silver, Gold and warehouse-load runs in one timeline.
