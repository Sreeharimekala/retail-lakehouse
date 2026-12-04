# Retail Lakehouse — hands-on Databricks project

An end-to-end, production-style **medallion pipeline** on Databricks, sized to run on
**Databricks Free Edition** (serverless only, `workspace` catalog). It follows the structure
and conventions of the HarinIT Databricks course capstone (Chapter 24) and exercises the
concepts from chapters 4-22 along the way.

```
 source files (CSV/JSON, 3 batches)          Unity Catalog:  <catalog>.{bronze|silver|gold|ops}
        │
        ▼  Auto Loader (incremental, checkpointed)
   BRONZE  *_raw        strings only · append only · _source_file/_batch_id/_ingested_at/_rescued_data
        │
        ▼  try_cast · normalise · validate · orphan checks · row_number dedupe · MERGE
   SILVER  customers · products · orders · order_items · payments · inventory
        │        └── rejected rows → ops.rejected_<entity> (rejection_reason)
        ▼
   GOLD    dim_date · dim_product (Type 1) · dim_customer (SCD2) · fact_sales · daily_sales · inventory_summary · v_sales
        │
        ▼
   QUALITY GATE  20+ checks → ops.validation_audit · CRITICAL failure fails the job
```

## What you will practise

| Course chapter | Where it shows up in this project |
|---|---|
| 3 Setup, 10 Unity Catalog | `00_setup_catalog` — catalog/schema/volume, three-level names, comments, grants |
| 4 SQL, 5 Python, 7 PySpark | every notebook: PySpark DataFrames + Spark SQL side by side |
| 8 Read & Write, 12 Data Ingestion | `02_bronze_ingest` — Auto Loader (`cloudFiles`), CSV vs JSON, `_metadata`, `_rescued_data` |
| 9 Delta Lake | MERGE everywhere, `DESCRIBE HISTORY`, time travel, `RESTORE`, `OPTIMIZE`, liquid clustering, `VACUUM` (`07`) |
| 11 Medallion | the whole repo — `_raw` suffix, `dim_`/`fact_`, quarantine tables, `_` metadata columns |
| 17 Data Warehousing | `04`/`05` — star schema, surrogate identity keys, SCD Type 1 & 2, point-in-time joins |
| 18 Data Quality & Testing | `src/retail_lakehouse/quality.py`, `06_quality_gate`, `tests/` (pytest) |
| 14 Lakeflow Jobs, 21 DevOps & CI/CD | `databricks.yml` + `resources/*.job.yml` (Asset Bundle), `.github/workflows/ci.yml` |
| 20 Monitoring | `ops.pipeline_runs`, `ops.validation_audit`, monitoring queries in `07` |
| 13 Declarative Pipelines | `sql/declarative_pipeline_variant.sql` — the same Silver/Gold as a Lakeflow pipeline, for comparison |

## Repository layout

```
retail-lakehouse/
├── notebooks/                     Databricks notebooks (source format) — run in order
│   ├── _common.py                 bootstrap: sys.path, widgets, cfg   (%run from each notebook)
│   ├── 00_setup_catalog.py        schemas, volume, ops tables
│   ├── 01_generate_source_data.py simulated source files for batch B001/B002/B003
│   ├── 02_bronze_ingest.py        Auto Loader → bronze.*_raw
│   ├── 03_silver_transform.py     cleanse / validate / quarantine / MERGE
│   ├── 04_gold_dimensions.py      dim_date, dim_product (T1), dim_customer (SCD2)
│   ├── 05_gold_facts.py           fact_sales, daily_sales, inventory_summary, v_sales
│   ├── 06_quality_gate.py         cross-layer checks, fails the job on CRITICAL
│   ├── 07_analytics_and_delta_features.py   business queries + Delta/UC features (exploration)
│   └── 99_reset.py                drop everything and start again
├── src/retail_lakehouse/          testable Python package imported by the notebooks
│   ├── config.py                  names, paths, batch/run ids
│   ├── sample_data.py             deterministic source simulator (with planned dirt)
│   ├── transforms.py              Silver cleansing / validation / dedupe
│   ├── quality.py                 reusable DQ framework (checks, audit, severity)
│   └── audit.py                   ops.pipeline_runs logging
├── tests/                         pytest unit tests (run locally or in CI, no Databricks needed)
├── sql/declarative_pipeline_variant.sql     Lakeflow Declarative Pipelines version (Chapter 13)
├── resources/retail_daily_load.job.yml      Lakeflow Job definition (Asset Bundle)
├── databricks.yml                 bundle root (dev / prod targets)
├── .github/workflows/ci.yml       CI: pytest + bundle validate
└── docs/                          architecture, data dictionary, operations runbook
```

## Quick start on Databricks Free Edition (≈ 30 min)

1. **Sign up** at databricks.com/learn/free-edition (personal e-mail, no card).
2. **Get the code into the workspace** — either:
   * **Git folder (recommended):** push this repo to GitHub → in Databricks: *Workspace → Create → Git folder* → paste the URL; or
   * **Upload:** *Workspace → your folder → ⋮ → Import* and upload `retail-lakehouse.zip` (importing a zip keeps the folder structure).
3. Open `notebooks/00_setup_catalog`, attach **Serverless**, press *Run all*. Leave the `catalog` widget as `workspace`.
4. Run the notebooks **in order** for batch **B001**: `01 → 02 → 03 → 04 → 05 → 06`. Read the markdown cells — each one explains the *why*.
5. Change the `batch_id` widget to **B002** and run `01 → 06` again. Look at `04` → `dim_customer` now has two versions for 25 customers.
6. Run **B003**. In `03` observe the replayed file: Bronze grows, Silver does **not** gain duplicates; 60 orders flip to `DELIVERED` and `fact_sales` follows.
7. Open `07_analytics_and_delta_features` and explore. Build a visualization from any `display()` and pin it to a dashboard.
8. **Schedule it:** *Jobs & Pipelines → Create job* → add the 7 notebooks as tasks in order (or deploy the bundle, below). Add a job parameter `batch_id`.

### Expected results (so you know it worked)

Produced by `python scripts/simulate_locally.py`, which runs the same transforms on your laptop:

| After batch | Bronze `orders_raw` (batch rows) | `silver.orders` total | rejected orders (batch) | `dim_customer` current / versions | `fact_sales` rows | Gate |
|---|---|---|---|---|---|---|
| B001 | 612 | 596 | 4 (2 unknown customer, 1 bad date, 1 invalid status) | 200 / 200 | 1 361 | PASS |
| B002 | 411 | 996 | 0 | 230 / **255** (25 customers changed segment → 2nd version) | 2 318 | PASS |
| B003 | 421 (incl. 50 replayed + 60 status updates) | 1 296 (**not** 1 346 – replay deduped) | 0 | 230 / 255 (unchanged) | 3 026 | PASS |

Also worth noticing in B001: 2 products are rejected (`abc` / negative price) and that *cascades* –
their 6 inventory rows and ~70 order items are rejected as `UNKNOWN_PRODUCT`. That is correct behaviour:
a fact row must never point at a product that does not exist in the dimension. Fix the source, re-run the batch,
and the MERGE picks them up.

## Run the tests locally (no Databricks account needed)

```bash
python -m venv .venv && source .venv/bin/activate        # Windows: .venv\Scripts\activate
pip install -r requirements-dev.txt                      # pyspark + pytest (needs Java 17+)
pytest -q
```

## Deploy as a Lakeflow Job with Asset Bundles

```bash
pip install databricks-cli            # or: brew install databricks
databricks auth login --host https://<your-workspace>.cloud.databricks.com
databricks bundle validate
databricks bundle deploy -t dev
databricks bundle run -t dev retail_daily_load --params batch_id=B001
```

## Where to go next (stretch goals)

* Replace `01_generate_source_data` with real files you upload to the volume.
* Convert Silver/Gold to a **Lakeflow Declarative Pipeline** using `sql/declarative_pipeline_variant.sql` and compare the code size.
* Add a **Databricks SQL dashboard** on `gold.v_sales` and an **alert** on `ops.validation_audit WHERE NOT passed`.
* Add `ops.ingestion_watermarks` and make Silver process only `_ingested_at > watermark` instead of `_batch_id = …`.
* Add a column mask on `dim_customer.email` (snippet in `07`) and a second user/group to test it.

## Licence

MIT — use it for learning, interviews and as a template for real projects.
