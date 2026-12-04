-- ============================================================================
-- Lakeflow Spark Declarative Pipelines (formerly DLT) version of the pipeline
-- Chapter 13 companion: compare this with notebooks 02-05.
--
-- How to try it (Free Edition supports serverless pipelines):
--   Jobs & Pipelines -> Create -> ETL pipeline -> add this file as source
--   -> default catalog: workspace, default schema: dlt_demo -> Run.
-- You declare WHAT each dataset is; Databricks works out order, incremental
-- refresh, retries and checkpoints. No .write, no MERGE, no checkpointLocation.
-- ============================================================================

-- ---------- BRONZE: streaming tables fed by Auto Loader ----------------------
CREATE OR REFRESH STREAMING TABLE orders_raw
COMMENT 'Raw orders, strings only, append only'
AS SELECT *, _metadata.file_path AS _source_file, current_timestamp() AS _ingested_at,
          regexp_extract(_metadata.file_path, 'batch_id=([^/]+)', 1) AS _batch_id
   FROM STREAM read_files('/Volumes/workspace/ops/raw/orders/',
                          format => 'json', inferColumnTypes => false);

CREATE OR REFRESH STREAMING TABLE order_items_raw
AS SELECT *, _metadata.file_path AS _source_file, current_timestamp() AS _ingested_at
   FROM STREAM read_files('/Volumes/workspace/ops/raw/order_items/',
                          format => 'json', inferColumnTypes => false);

CREATE OR REFRESH STREAMING TABLE customers_raw
AS SELECT *, _metadata.file_path AS _source_file, current_timestamp() AS _ingested_at
   FROM STREAM read_files('/Volumes/workspace/ops/raw/customers/',
                          format => 'csv', header => true, inferColumnTypes => false);

-- ---------- SILVER: materialized views with EXPECTATIONS ---------------------
-- A batch materialized view (not streaming) because row_number() dedupe needs the whole key.
CREATE OR REFRESH MATERIALIZED VIEW customers (
    CONSTRAINT valid_customer_id EXPECT (customer_id IS NOT NULL)   ON VIOLATION DROP ROW,
    CONSTRAINT valid_email       EXPECT (email RLIKE '^[^@\\s]+@[^@\\s]+\\.[^@\\s]+$') ON VIOLATION DROP ROW
)
COMMENT 'Latest version per customer'
AS
WITH typed AS (
    SELECT trim(customer_id) AS customer_id, trim(first_name) AS first_name, trim(last_name) AS last_name,
           lower(trim(email)) AS email, trim(phone) AS phone, trim(city) AS city, trim(state) AS state,
           upper(trim(country)) AS country, trim(segment) AS segment,
           try_to_timestamp(updated_at) AS updated_at, _batch_id, _ingested_at
    FROM customers_raw
)
SELECT * EXCEPT (rn) FROM (
    SELECT *, row_number() OVER (PARTITION BY customer_id ORDER BY updated_at DESC, _ingested_at DESC) AS rn FROM typed
) WHERE rn = 1;

CREATE OR REFRESH MATERIALIZED VIEW orders (
    CONSTRAINT valid_order_id  EXPECT (order_id IS NOT NULL)                                             ON VIOLATION DROP ROW,
    CONSTRAINT valid_date      EXPECT (order_date IS NOT NULL)                                           ON VIOLATION DROP ROW,
    CONSTRAINT valid_status    EXPECT (status IN ('PLACED','PAID','SHIPPED','DELIVERED','CANCELLED','RETURNED')) ON VIOLATION DROP ROW,
    CONSTRAINT known_customer  EXPECT (customer_id IN (SELECT customer_id FROM customers))               -- warn only: metric recorded, row kept
)
AS
WITH typed AS (
    SELECT trim(order_id) AS order_id, trim(customer_id) AS customer_id,
           CAST(try_to_timestamp(order_date) AS DATE) AS order_date, try_to_timestamp(order_ts) AS order_ts,
           upper(trim(status)) AS status, upper(trim(channel)) AS channel,
           try_to_timestamp(updated_at) AS updated_at, _batch_id, _ingested_at
    FROM orders_raw
)
SELECT * EXCEPT (rn) FROM (
    SELECT *, row_number() OVER (PARTITION BY order_id ORDER BY updated_at DESC, _ingested_at DESC) AS rn FROM typed
) WHERE rn = 1;

-- Dropped rows are NOT stored anywhere: keep a quarantine dataset if you need to investigate them.
CREATE OR REFRESH MATERIALIZED VIEW orders_quarantine
AS SELECT *, CASE WHEN CAST(try_to_timestamp(order_date) AS DATE) IS NULL THEN 'BAD_ORDER_DATE'
                  WHEN upper(trim(status)) NOT IN ('PLACED','PAID','SHIPPED','DELIVERED','CANCELLED','RETURNED') THEN 'INVALID_STATUS'
             END AS rejection_reason
   FROM orders_raw
   WHERE CAST(try_to_timestamp(order_date) AS DATE) IS NULL
      OR upper(trim(status)) NOT IN ('PLACED','PAID','SHIPPED','DELIVERED','CANCELLED','RETURNED');

CREATE OR REFRESH MATERIALIZED VIEW order_items (
    CONSTRAINT positive_qty EXPECT (quantity > 0) ON VIOLATION DROP ROW,
    CONSTRAINT known_order  EXPECT (order_id IN (SELECT order_id FROM orders)) ON VIOLATION DROP ROW
)
AS SELECT trim(order_item_id) AS order_item_id, trim(order_id) AS order_id, trim(product_id) AS product_id,
          try_cast(quantity AS INT) AS quantity, try_cast(unit_price AS DECIMAL(12,2)) AS unit_price,
          coalesce(try_cast(discount AS DECIMAL(12,2)), 0) AS discount,
          CAST(try_cast(quantity AS INT) * try_cast(unit_price AS DECIMAL(12,2)) - coalesce(try_cast(discount AS DECIMAL(12,2)), 0) AS DECIMAL(14,2)) AS line_amount
   FROM order_items_raw;

-- ---------- SCD2 with AUTO CDC (the managed alternative to the hand-written MERGE in 04) -----
CREATE OR REFRESH STREAMING TABLE dim_customer_scd2;

CREATE FLOW dim_customer_scd2_flow AS AUTO CDC INTO dim_customer_scd2
FROM STREAM customers_raw
KEYS (customer_id)
SEQUENCE BY updated_at
COLUMNS * EXCEPT (_source_file, _ingested_at, _rescued_data)
STORED AS SCD TYPE 2
TRACK HISTORY ON (first_name, last_name, email, phone, city, state, country, segment);

-- ---------- GOLD: materialized views --------------------------------------------
CREATE OR REFRESH MATERIALIZED VIEW daily_sales
COMMENT 'Daily net revenue by channel'
AS SELECT o.order_date, o.channel,
          count(DISTINCT o.order_id) AS orders, sum(i.quantity) AS units,
          sum(CASE WHEN o.status NOT IN ('CANCELLED','RETURNED') THEN i.line_amount ELSE 0 END) AS net_revenue
   FROM order_items i JOIN orders o USING (order_id)
   GROUP BY o.order_date, o.channel;
