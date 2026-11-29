---
title: "Building a small data platform, and the two bugs that hid inside it"
subtitle: "From raw CSV files to a warehouse you can query, using Spark, MinIO, Postgres and ClickHouse"
tags: data-engineering, apache-spark, clickhouse, postgresql, python
---

I wanted a data project that looked like the real thing but could run on a laptop. So I took the public Olist dataset, a Brazilian e-commerce marketplace with about 99,000 orders, and built a pipeline around it. Raw files go in at one end. Clean, organized tables come out at the other, ready for someone to ask questions like "which product categories earn the most?"

The pipeline works. This post is about how it is put together, why I made the choices I did, and the two bugs I found while cleaning it up. Neither bug showed any error. Both only showed up when I looked closely. I'll also say plainly what the project does not do yet.

## The architecture

The pipeline follows the "medallion" pattern. Data moves through three layers, and each layer is cleaner than the one before.

```mermaid
flowchart LR
  CSV[Olist CSV files] --> ING[Ingestion]
  ING --> BR[(Bronze<br/>raw copy)]
  BR --> SIL[Silver<br/>cleaned]
  SIL --> GLD[Gold<br/>analytics tables]
  GLD --> CH[(ClickHouse<br/>warehouse)]
  PG[(Postgres<br/>run records)] -.-> ING
  PG -.-> GLD
  PG -.-> CH
```

Here is what each box does.

- **Ingestion** copies the CSV files into object storage. It records how many rows each file had and a fingerprint of the file, so I can later prove nothing changed.
- **Bronze** is that raw copy, kept exactly as it arrived. If anything goes wrong downstream, I can always start again from here.
- **Silver** is the same data after cleaning. Columns get proper types, duplicates are removed, and obviously broken rows are caught.
- **Gold** reshapes the clean data into tables designed for analysis, a layout called a star schema.
- **ClickHouse** is the warehouse. It loads the latest Gold output and answers queries quickly.
- **Postgres** does no data work. It is the logbook, and it remembers which runs happened and whether they succeeded.

Object storage is MinIO, which behaves like Amazon S3 but runs locally. Spark does the transformations. Everything starts from a single `docker-compose.yml` file.

## The tables in each layer

**Bronze and Silver** have the same nine datasets, because Silver is a cleaned version of Bronze:

| Dataset | What it contains |
|---|---|
| orders | One row per order, with status and timestamps |
| order_items | The products inside each order, with price and freight |
| order_payments | How each order was paid |
| order_reviews | Customer review scores and comments |
| customers | Customer location details |
| products | Product details such as category and size |
| sellers | Seller location details |
| geolocation | Zip code to coordinates |
| category_translation | Product category names, Portuguese to English |

**Gold** has ten tables. Seven are dimensions, which describe things. Three are facts, which record events.

| Table | Type | What it describes |
|---|---|---|
| dim_customer | Dimension | Customers, with their history |
| dim_date | Dimension | Calendar dates |
| dim_order | Dimension | Orders and their status |
| dim_payment_type | Dimension | Credit card, voucher, and so on |
| dim_product | Dimension | Products and categories |
| dim_review | Dimension | Review details |
| dim_seller | Dimension | Sellers |
| fact_sales | Fact | What was sold |
| fact_payments | Fact | Payments made |
| fact_reviews | Fact | Reviews given |

A question like "revenue by product category per month" becomes a join between `fact_sales`, `dim_product` and `dim_date`. That is the point of a star schema. The questions people ask map directly onto the tables.

Here is how the Gold tables connect. Each line is a key that a fact table uses to point at a dimension.

```mermaid
erDiagram
  dim_customer ||--o{ fact_sales : customer_key
  dim_product  ||--o{ fact_sales : product_key
  dim_seller   ||--o{ fact_sales : seller_key
  dim_order    ||--o{ fact_sales : order_key
  dim_date     ||--o{ fact_sales : order_date_key

  dim_order        ||--o{ fact_payments : order_key
  dim_payment_type ||--o{ fact_payments : payment_type_key
  dim_date         ||--o{ fact_payments : payment_date_key

  dim_order  ||--o{ fact_reviews : order_key
  dim_review ||--o{ fact_reviews : review_key
  dim_date   ||--o{ fact_reviews : review_date_key
```

Every fact row stores keys, not names. `fact_sales` has one row per item in an order. `fact_payments` has one row per payment on an order, since an order can be paid in several parts. `fact_reviews` has one row per review. `dim_date` is shared by all three facts, and `dim_order` ties them together, so you can follow one order across sales, payments and reviews.

**Postgres** holds the bookkeeping, and nothing else. `batch_runs` has one row per ingestion, `ingestion_manifests` one row per file ingested, `gold_batch_runs` one row per Gold build, and `pipeline_stage_runs` one row per Silver run or warehouse load. A view called `pipeline_run_history` stacks all four into one timeline.

## Design decisions

**Immutable, versioned snapshots (every run gets its own folder, and finished folders are never changed).** Each ingestion is stamped with a batch ID, and each Gold build with a run number. Output goes into a write-once folder named after that ID. If someone tries to write into a folder that already exists, the job stops with an error instead of overwriting. That might sound harsh, but a reused run number means something is wrong, and I would rather find out right away. It also makes history cheap, because the state of the data at any past run is just a folder. Ingestion works the same way: it is batch ingestion of full snapshots, tagged with a batch ID, not incremental ingestion.

**Deterministic surrogate keys (keys are computed, not counted).** Each Gold table needs a unique key for every row. The usual approach is a counter that goes up by one. I used a hash instead, a fixed-length fingerprint calculated from the row's business identifiers. Rebuild the table tomorrow and every row gets the same key as before. No lookup, no coordination. I checked this by building Gold twice from the same data and comparing every row of every table. They matched.

**Write-audit-publish with data-quality gates (check first, publish second).** Gold builds all ten tables in memory, then audits them: keys must be unique, required columns can't be empty, and every fact row must point to a real dimension row. Only if everything passes does the data get published. A bad run never reaches the warehouse.

**Slowly changing dimension, type 2, with point-in-time joins (customers keep their history).** If a customer moves to another city, the old address should not disappear. The customer table keeps the old row, marks it as expired with a `valid_to` date and adds a new current one. Fact rows then join to the version that was valid on the order date. It matters because an order placed while someone lived in Bangalore should still say Bangalore, even after they move.

**Idempotent, reconciled loads (reloading is safe).** The warehouse load deletes anything already loaded for that run, inserts the data again and then counts rows on both sides. If the counts differ, it fails. Running the load twice, or after a crash, can't leave duplicates.

**Control plane separated from the data plane (the logbook is separate from the data).** Postgres records what happened, and object storage holds the data. Each can be inspected or rebuilt without touching the other.

**Transactional run ledger (every stage writes its own record, including why it failed).** Ingestion, Silver, Gold and the warehouse load all record a status of running, success or failed. A failed stage also stores the exception text. One small block of code owns this logic, so a new stage can't forget the failure path.

## Bugs and challenges

**The customer history that never worked.** The customer table was supposed to keep history, and the code for it existed. But to find the old customers, it looked in a folder that nothing wrote to anymore. I had changed the folder layout earlier and missed this one place. On top of that, a helper function caught every error and answered "no previous data yet." So each run quietly rebuilt customers from scratch. History was never kept, and nothing ever complained.

The fix had two parts. I removed the helper that hid errors, so a failed read now fails the run and says why. I also put all the folder naming in one small piece of code. Before that, four different files each built the path by hand, and one of them had gone out of date.

**The failed run that left no trace.** When ingestion started, it wrote "running" into the logbook. When it finished, it changed that to "success", or to "failed" on error. The problem was that none of this was saved until the very end. When something failed, the code undid its work, and that undid the "running" entry as well. Then it tried to mark the entry "failed" and found nothing to update. A failed ingestion left no record at all.

I wrote a test for this first. It forced a failure and checked the logbook. The logbook was empty. Then I fixed it by wrapping the whole thing in one block that saves "running" immediately, saves "success" only if everything worked, and saves "failed" otherwise. Now no script can forget the failure case.

That fix exposed two gaps next to it. A failed run recorded that it failed, but not why, so I added an error column and every failure now stores the exception text. And only ingestion and Gold were logged. Silver and the warehouse load now write the same kind of record, so one query shows the whole history of a pipeline run.

A related problem: Silver and Gold each picked "the latest batch" on their own, so a new ingestion landing in between could leave them working on different data. The orchestrator now picks the batch once and hands it to both.

**Proving the customer history on real data.** For a while, the only evidence that customer history worked was a unit test that simulated a move. The Olist dataset is a fixed snapshot, so nothing in it ever changes between runs. To test the real thing, I built a sandbox: its own Postgres database, storage bucket and ClickHouse database. I ran the whole pipeline on the original data, then ran it again on a copy where five customers had moved to Bangalore, and loaded the result into ClickHouse.

The result was what it should be. The customer table went from 99,441 rows to 99,446. Each of the five customers had two rows: the old city, expired at the time of the second batch, and Bangalore, current. Nobody else got a second row. The five orders those customers had placed still pointed at the old version, which is correct because they were placed before the move. The change was one I introduced myself, so this shows the logic works on the real data and the real pipeline, not that real customers moved.

**The error handlers that said too much.** Two places in the Gold step caught every possible exception. One covered cleanup after a failure, and one released cached data. The first now catches only database errors and bad run numbers, the two things that can really go wrong there. The second was not needed at all, because stopping Spark already frees the cache. I deleted it.

**The speed-up that did nothing.** A full Gold build took six or seven minutes. I assumed Spark was repeating work, so I added caching everywhere. It made no difference. The timings moved around by about as much as they do between any two runs, so I reverted the change.

The real cause was in the logs, which I had been ignoring as noise. Spark was spending two to four minutes just starting up. It was re-downloading libraries it already had, and it printed errors while doing so. I pointed it at the local copies instead, and startup dropped to under 30 seconds. The whole run now takes about three minutes, and the output is identical. The lesson I took away is to measure before optimizing, and to read the errors you have gotten used to ignoring.

## Honest limits

- **It is small.** Spark runs on one machine against a dataset that fits comfortably in memory. Nothing here has been tested at a scale where Spark's design really matters.
- **Ingestion is not incremental.** Every batch uploads all nine files in full. There is no watermark and no change detection, which is fine at this size and would not be at a larger one.
- **The customer history is keyed on the order-level customer ID.** In Olist each order gets its own `customer_id`, so the history follows that ID, not the person behind it.
- **Some setup is manual.** The ClickHouse tables and the storage bucket have to be created by hand, and the database changes are applied with a SQL file.
- **The timings are from one laptop** and a handful of runs. Treat them as a story about what went wrong, not as a benchmark.

I started this project to learn what a data platform looks like end to end, and the most useful parts turned out to be the dull ones: the logbook, the checks before publishing, the rule that finished output never changes. The bugs I found were not clever. They were small gaps between pieces that each looked right on their own. If you are building something similar, test the failure path early and be suspicious of any code that handles errors by saying nothing. The code is on GitHub at `niteesh-reddy-g/shopflow-data-platform`, and I'd be glad to hear how you would have done it differently.
