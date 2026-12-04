# Data dictionary

Catalog: `workspace` on Free Edition (`retail_dev` / `retail_prod` in a company workspace). Names below omit the catalog.

## Source files → Bronze (`bronze.<entity>_raw`)

All Bronze columns are `STRING`. Every Bronze table also has:
`_source_file`, `_ingested_at`, `_batch_id` (from the folder name), `_source_system` = `retail_oltp`, `_rescued_data`.

| Entity | Format | Business key | Columns |
|---|---|---|---|
| customers | CSV | `customer_id` | first_name, last_name, email, phone, city, state, country, segment, updated_at |
| products | CSV | `product_id` | product_name, category, sub_category, unit_price, cost, updated_at |
| orders | JSON lines | `order_id` | customer_id, order_date, order_ts, status, channel, updated_at |
| order_items | JSON lines | `order_item_id` | order_id, product_id, quantity, unit_price, discount |
| payments | JSON lines | `payment_id` | order_id, payment_method, amount, payment_ts, status |
| inventory | CSV | `snapshot_date + product_id + warehouse_id` | on_hand_qty, reserved_qty |

## Silver (`silver.<entity>`) — typed, validated, one row per business key

| Table | Typed columns | Validation rules (→ `ops.rejected_<entity>.rejection_reason`) |
|---|---|---|
| customers | email lower-cased, country upper-cased, `updated_at TIMESTAMP` | NULL_CUSTOMER_ID, NULL_EMAIL, INVALID_EMAIL, BAD_UPDATED_AT |
| products | `unit_price/cost DECIMAL(12,2)` | NULL_PRODUCT_ID, UNPARSEABLE_PRICE, NON_POSITIVE_PRICE, BAD_UPDATED_AT |
| orders | status/channel upper-cased, `order_date DATE`, `order_ts TIMESTAMP` | NULL_ORDER_ID, BAD_ORDER_DATE, INVALID_STATUS, INVALID_CHANNEL, UNKNOWN_CUSTOMER, NULL_CUSTOMER_ID |
| order_items | `quantity INT`, `unit_price/discount DECIMAL(12,2)`, **`line_amount` = qty × price − discount** | NULL_ORDER_ITEM_ID, NON_POSITIVE_QUANTITY, INVALID_UNIT_PRICE, UNKNOWN_ORDER, UNKNOWN_PRODUCT |
| payments | `amount DECIMAL(14,2)`, `payment_ts TIMESTAMP` | NULL_PAYMENT_ID, INVALID_AMOUNT, INVALID_STATUS, UNKNOWN_ORDER |
| inventory | `snapshot_date DATE`, qty INT, **`available_qty` = on_hand − reserved** | BAD_SNAPSHOT_DATE, INVALID_ON_HAND, UNKNOWN_PRODUCT |

Every Silver table also carries `_batch_id`, `_source_file`, `_ingested_at`, `_silver_updated_at`.
Valid status values: orders `PLACED|PAID|SHIPPED|DELIVERED|CANCELLED|RETURNED`; payments `SUCCESS|FAILED|PENDING|REFUNDED`.

## Gold

### `gold.dim_date` — grain: one day (2024-01-01 … 2026-12-31)
`date_key INT (yyyymmdd)`, date, year, quarter, month, month_name, day, day_of_week, day_name, week_of_year, is_weekend, year_month

### `gold.dim_product` — grain: one product (SCD Type 1)
`product_key BIGINT IDENTITY`, product_id, product_name, category, sub_category, unit_price, cost, `margin_pct`, source_updated_at, _batch_id, _updated_at

### `gold.dim_customer` — grain: one customer **version** (SCD Type 2)
`customer_key BIGINT IDENTITY`, customer_id, first_name, last_name, full_name, email, phone, city, state, country, segment,
`effective_from` (first version = 1900-01-01), `effective_to` (current = 9999-12-31), `is_current`, source_updated_at, `row_hash`, _batch_id, _updated_at
Tracked attributes (a change creates a new version): first_name, last_name, email, phone, city, state, country, segment.

### `gold.fact_sales` — grain: one order item
order_item_id (PK), order_id, order_date, date_key, customer_key (as of order_ts), customer_id, product_key, product_id,
quantity, unit_price, discount, `gross_amount` = qty × price, `net_amount` = gross − discount, order_status, channel,
payment_method, payment_status, `is_revenue` (= status not in CANCELLED/RETURNED), _batch_id, _updated_at.
Unresolved dimension keys are written as `-1` and fail the quality gate.

### `gold.daily_sales` — grain: order_date × channel
orders (**distinct** order_id), order_lines, units, gross_revenue, discounts, net_revenue, cancelled_returned_amount, avg_order_value

### `gold.inventory_summary` — grain: product × warehouse (latest snapshot)
snapshot_date, product_id, product_name, category, warehouse_id, on_hand_qty, reserved_qty, available_qty, units_sold_7d, is_low_stock (<20), days_of_cover

### `gold.v_sales` — view for BI
fact_sales joined to all three dimensions; use this (not the fact) in Power BI / Databricks SQL.

## Ops

| Table | Grain | Key columns |
|---|---|---|
| `ops.pipeline_runs` | one row per (run, step, table) | run_id, batch_id, step, table_name, status, rows_read/written/rejected, duration_sec, message |
| `ops.validation_audit` | one row per check per run | check_name, severity (CRITICAL/WARNING), table_name, passed, observed_value, expected_value, detail |
| `ops.rejected_<entity>` | one row per rejected source row | all Silver columns + rejection_reason, _batch_id, _run_id, _rejected_at |

## Sample-data facts you can rely on (seeded)

* 200 customers (B001) + 30 new (B002); customers C00001–C00025 change `segment` → Corporate in B002.
* 40 products (B001) + 5 new and 10 re-priced (B002). In B001, P0004 has a negative price and P0006 has `abc` → both rejected, which cascades to their inventory rows and order items (`UNKNOWN_PRODUCT`).
* Orders: 600 (B001) + 400 (B002) + 300 new + 60 status updates + 50 replayed (B003).
* In B001: 2 orders reference unknown customers, 1 has status `SHIPED`, 1 has date `2025/13/45`, 1 is `delivered` (lower case → accepted, normalised).
