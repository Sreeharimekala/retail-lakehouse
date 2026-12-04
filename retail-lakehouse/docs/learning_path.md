# Learning path — work through the project in 7 sessions

Each session: read the course chapter(s) first (harinit.com/academy/databricks), then do the notebook,
then the exercise. Budget ≈ 1–2 hours per session.

## Session 1 — Platform & setup  (chapters 1, 2, 3, 10)
* Notebook `00_setup_catalog`.
* Understand: workspace vs catalog vs schema vs table vs volume; why serverless means "no cluster to manage".
* Exercise: run `SHOW GRANTS ON SCHEMA workspace.gold`, then `DESCRIBE SCHEMA EXTENDED workspace.ops`. Where is the volume stored?

## Session 2 — Files in, Bronze out  (chapters 8, 12)
* Notebooks `01_generate_source_data`, `02_bronze_ingest` for **B001**.
* Understand: Auto Loader checkpoint + schema location, `_metadata.file_path`, `_rescued_data`, why strings-only.
* Exercise: open one JSON file in the volume, change a number to text, save it under a **new** `batch_id=B001b` folder and re-run `02`. Where does the bad value end up? (Answer: Bronze, as a string; nothing failed.)

## Session 3 — Silver: cleansing, validation, MERGE  (chapters 6, 7, 9, 11)
* Notebook `03_silver_transform` for B001. Read `src/retail_lakehouse/transforms.py` side by side.
* Understand: `try_cast` vs `cast` under ANSI mode; `row_number()` dedupe; left-anti orphan checks; MERGE semantics.
* Exercise: run `03` **twice** for B001. Compare `DESCRIBE HISTORY silver.orders` — the second MERGE wrote 0 inserted rows. Explain why `append` would have been wrong.
* Exercise: add a rule "phone must start with +91" to `clean_customers`, add a unit test in `tests/test_transforms.py`, run `pytest`.

## Session 4 — Star schema & SCD  (chapter 17)
* Notebooks `04_gold_dimensions`, `05_gold_facts` for B001, then run **B002** end to end (`01 → 06`).
* Understand: surrogate vs business keys; Type 1 vs Type 2; point-in-time joins; why `count(DISTINCT order_id)`.
* Exercise: pick a customer with two versions (`04`, last cell). Query `fact_sales` for them — which orders carry the old `customer_key` and which the new one? Why?

## Session 5 — Quality & testing  (chapter 18)
* Notebook `06_quality_gate`; read `quality.py`; run the `tests/` folder.
* Understand: six quality dimensions; why counts alone lie (test `test_count_match_can_hide_missing_and_duplicate_keys`); severity levels.
* Exercise: break the pipeline on purpose — in `05`, change the `fact_sales` join on `dim_product` to `inner` and run B003. Which checks fail? Revert.

## Session 6 — Late data & idempotency  (chapters 9, 16)
* Run **B003** (`01 → 06`). Watch `03` (replayed orders, status updates) and `05` (`fact_sales` rows updated, not inserted).
* Understand: late-arriving updates, `updated_at >= t.updated_at` guard, time travel / `RESTORE`.
* Exercise: `RESTORE TABLE workspace.silver.orders TO VERSION AS OF <version before B003>`, re-run `03` for B003, confirm the counts come back identical.

## Session 7 — Operate it like production  (chapters 13, 14, 19, 20, 21, 22)
* Create the Lakeflow Job (UI or `databricks bundle deploy`), run it with `batch_id=B003`, look at the run graph.
* Notebook `07_analytics_and_delta_features`; build one visualization and a dashboard on `gold.v_sales`.
* Create a Databricks SQL **alert** on `ops.validation_audit WHERE NOT passed`.
* Exercise: deploy `sql/declarative_pipeline_variant.sql` as a Declarative Pipeline into schema `dlt_demo` and compare: lines of code, how expectations report, what you lose (quarantine rows) and gain (managed incremental refresh, `AUTO CDC` SCD2).

## Interview-ready talking points you will be able to back with this repo
1. Why Bronze is strings-only and append-only, and how you rebuilt Silver from it.
2. How you made a pipeline idempotent (MERGE on business keys, dedupe before MERGE, delete-by-batch on reject tables).
3. How you implemented SCD2 in one atomic MERGE and why facts join point-in-time.
4. Why "row counts match" is not a data-quality check, and what your gate checks instead.
5. How the job is deployed (Asset Bundle, dev/prod targets, CI running pytest).
