# Lab 12 — Data Pipeline Automation: Quick Report

## Environment (Part A)
Option 2 (own laptop): Docker Desktop running the dev container image
`mcr.microsoft.com/devcontainers/python:3.12-bookworm` with the lab folder mounted, then
`.devcontainer/setup.sh` (Airflow 3.4.0, dbt Core 1.12 + dbt-duckdb, DuckDB 2.0).
Port 8080 on the host was already used by another container, so the Airflow UI was mapped to
**localhost:8090** instead.

## Part B — Pipeline by hand
`make el` loaded raw.customers (20), raw.products (10), raw.sales (244).
`make transform` built 8 models (3 staging views, 5 dw tables). `make test`: 17 PASS, 1 WARN.

**1. pandas → SQL in `stg_sales.sql`**

| pandas (Practice 10) | dbt SQL |
|---|---|
| `pd.to_datetime(errors="coerce")` | `try_cast(trim(order_date) as date)` |
| `pd.to_numeric(...).fillna(0)` | `coalesce(try_cast(trim(quantity) as integer), 0)` |
| `drop_duplicates("order_id")` | `qualify row_number() over (partition by order_id order by _source_file desc) = 1` |
| drop negative quantity | `where quantity >= 0` |

**2. Where did 3 rows go? (244 → 241)**

| Step | Rows | Removed |
|---|---|---|
| raw.sales | 244 | |
| dedup (order_id 1011 appears twice) | 243 | 1 duplicate |
| `where quantity >= 0` (order 1241, qty = -1) | 242 = staging.stg_sales | 1 negative |
| fact_sales `where order_date is not null` (order 1242, unreadable date) | 241 = dw.fact_sales | 1 bad date |

Proof: `SELECT order_id, count(*) FROM raw.sales GROUP BY 1 HAVING count(*)>1` → 1011;
`... WHERE try_cast(trim(quantity) AS INT) < 0` → 1241;
`SELECT order_id FROM staging.stg_sales WHERE order_date IS NULL` → 1242.
(Order 1243 has an empty quantity: it is kept with quantity 0, same as `fillna(0)`.)

**3. The warning** is `not_null_stg_sales_order_date` (1 row, order 1242). In
`staging/schema.yml` it has `severity: warn`: the bad-date row is a *known, handled* problem
(staging keeps it, `fact_sales` filters it out), so it should be reported but must not stop
the pipeline. An `error` is for problems that would put wrong data in the warehouse.

**4. Build order.** `fact_sales.sql` selects `from {{ ref('stg_sales') }}`. Every `ref()` is a
dependency edge; dbt parses all models into a DAG and builds them in topological order
(staging → dims → fact → mart). No manual ordering is needed.

## Part C — Airflow
DAG `retail_pipeline` unpaused and triggered: all 5 tasks green.

- **report** log: monthly revenue per category, 2024-01 … 2024-06 (18 rows).
- **extract_load** XCom: `{'customers': 20, 'products': 10, 'sales': 244}`.
- In `dags/retail_pipeline.py`: schedule `@daily` (cron `0 0 * * *`), `catchup=False`;
  retries `1` with `retry_delay` 20 s (`dbt_test` overrides `retries=0`, since a failed data
  test will not fix itself); order set by `loaded >> dbt_run >> dbt_test >> report()`.

## Part D — Automation in action
**Scenario 1 (`make new-day`)**: re-trigger, all green, report now includes **2024-07**
(Rp 81,300,000). No code changed: `extract_load` reads `sales_*.csv` with a glob.

**Scenario 2 (`make break`)**: `check_source_files`, `extract_load`, `dbt_run` = success;
**`dbt_test` = failed** on `relationships_fact_sales_customer_id__..._ref_dim_customer_`
("Got 1 result, configured to fail if != 0", customer_id 999 does not exist).
**`report` = upstream_failed (did not run)**, which is good: no wrong numbers get published
downstream. `make fix` → re-trigger → all green.

**Discussion.** Yes: `dbt_run` had *already* written the bad row:
`SELECT * FROM dw.fact_sales WHERE customer_id = 999` returned order 1289. The test only
detected it afterwards. To stop it earlier:

- `dbt build` runs each model's tests right after building it and **skips everything
  downstream** of a failing test (e.g. the mart would not be rebuilt with bad data);
- put the `relationships` test on **staging/source** (`stg_sales.customer_id → stg_customers`)
  so it fails *before* the `dw` tables are built;
- write-audit-publish: build into a temporary schema, test, then swap into `dw` only if green.

## Part E — Exercises
| # | File | What |
|---|---|---|
| 1 | `dbt/models/marts/mart_sales_region_month.sql` | orders, units, revenue per region per month (joins `dim_customer`, `dim_date`) |
| 2 | `mart_top5_products_per_category.sql` | `ROW_NUMBER() OVER (PARTITION BY category ...)` + `QUALIFY <= 5` |
| 3 | `mart_revenue_growth.sql` | `LAG(revenue)` → `growth_pct` month over month |
| 4 | `mart_top_customers.sql` | total spending per customer, `RANK()` |
| 5 | `marts/schema.yml` | `accepted_values` on `dim_product.category` (Electronics, Furniture, Accessories) |
| 6 | `dags/retail_pipeline.py` | new task `export_monthly_revenue` after `report` → `data/export/monthly_revenue.csv` |

Result: `make transform` 12/12 PASS, `make test` 18 PASS + 1 WARN (19 tests), DAG run with
6 tasks all green and the CSV written. Note: DuckDB does not allow `QUALIFY` together with
`GROUP BY ALL`, so the top-5 model uses an explicit `GROUP BY`.

Sample results: revenue growth Feb +130.0 %, Mar −27.3 %, Jul −37.7 %; top customer
Nanda Pratama (Papua) Rp 65,900,000; top product per category: Phone, Chair, Keyboard.

## Lessons learned
1. **Split the pipeline into steps.** One big script becomes E+L (Python), T (dbt SQL),
   QC (dbt tests), orchestration (Airflow). When something breaks, the red task shows *where*.
2. **ELT: load raw first, clean later.** Raw tables keep the source data untouched
   (`all_varchar`), so every cleaning rule is visible, versioned SQL and can be re-run.
3. **dbt `ref()` gives dependencies for free**: build order and lineage come from the code.
4. **Tests are the quality gate.** `unique / not_null / relationships` replace the hand-written
   `qc` dict; `severity: warn` vs `error` separates known issues from blocking ones.
5. **Airflow automates the "when" and "what if"**: schedule, retries, logs, XCom, and
   downstream tasks are skipped when an upstream task fails.
6. **Testing after loading is too late.** The bad row was already in `dw.fact_sales` when the
   test failed; test earlier (staging/sources, `dbt build`, write-audit-publish).
7. **New data needs no code change** when the loader is file-pattern based (`sales_*.csv`).
8. **Same environment for everyone** via the dev container; also learned to check ports
   (8080 was taken, remapped to 8090).
