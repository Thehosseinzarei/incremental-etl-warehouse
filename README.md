# Incremental ETL Warehouse with SCD Type 2

A small but complete data-warehouse load the way it is done in practice:
three CDC-style source batches loaded incrementally into a star schema
(SQLite), with a **Slowly Changing Dimension Type 2** customer dimension,
**idempotent upserts** for facts, **quarantine** for invalid rows, a
**watermark**, and an **audit log** per load — Python standard library
only, every behaviour unit tested.

**Author:** Hossein Zarei Karyani — Big Data, Python Automation & SQL Reporting
**Portfolio:** https://thehosseinzarei.github.io/

## Quick start

```bash
python main.py                        # 2,500 initial customers, seed 42
python main.py --customers 5000 --seed 7
python -m unittest discover -s tests -v
```

Requires Python 3.10+. No third-party dependencies (`requirements.txt`
documents that). The run writes `output/warehouse.db` (open it with any
SQLite tool and query the views) and `output/report.json`.

## How it works

1. **Source** (`generate_data.py`) — deterministic synthetic batches for
   Jan–Jun 2025. Batch 1 is the initial load (2,500 customers); batches 2
   and 3 carry only changed/new customers plus new orders. Batch 3 also
   contains the messy reality: 300 late-arriving orders dated Jan–Mar,
   80 corrections to already-loaded orders, 60 in-batch duplicates, and
   40 invalid rows (non-positive amounts, unknown customers).
2. **Dimension** (`dim_customer`, SCD Type 2) — a segment, region or
   status change closes the current row (`effective_to` = day before
   the change) and inserts a new version. Unchanged customers (detected
   by row hash) create no version. History is never overwritten.
3. **Facts** (`fact_orders`) — upsert on the natural key `order_id`:
   new orders insert, corrections update in place, unchanged rows are
   skipped. Each fact stores the `customer_sk` of the dimension version
   effective **on the order date**, so a late January order from a
   customer who became premium in March is still attributed to retail.
4. **Quarantine** (`quarantine_orders`) — invalid orders are stored with
   a reason (`non_positive_amount`, `unknown_customer`) instead of
   failing the load or silently disappearing.
5. **Watermark + audit** — `etl_watermark` rejects batches older than
   the last load; replaying the last batch is a verified no-op.
   `etl_run_log` records in / inserted / updated / unchanged /
   quarantined counts for every load. Each batch loads in one
   transaction: all or nothing.
6. **Reporting views** — `v_monthly_revenue`, `v_revenue_by_segment`
   (point-in-time SCD2 join) and `v_current_customers` are plain SQL
   views in the database, ready for a dashboard tool.

## Real run output

Run on 2026-12-30, deterministic (seed 42):

```
Incremental ETL warehouse | seed 42 | initial customers 2,500
load 2025-02-01: customers in 2,500 (new versions 2,500, unchanged 0) | orders in 2,048 (inserted 2,048, updated 0, unchanged 0, quarantined 0)
load 2025-04-01: customers in 360 (new versions 360, unchanged 0) | orders in 4,068 (inserted 4,068, updated 0, unchanged 0, quarantined 0)
load 2025-07-01: customers in 370 (new versions 370, unchanged 0) | orders in 7,064 (inserted 6,884, updated 80, unchanged 0, quarantined 40)
replay 2025-07-01: inserted 0, updated 0, new versions 0 -> idempotent: True

Warehouse: 2,720 current customers, 3,230 dimension versions (498 customers changed at least once), 13,000 fact orders, 40 quarantined rows

Monthly completed revenue (v_monthly_revenue):
  2025-01  orders  2,050  EUR   480,244.55
  2025-02  orders  1,924  EUR   461,697.16
  2025-03  orders  2,143  EUR   532,304.38
  2025-04  orders  1,957  EUR   495,615.25
  2025-05  orders  2,164  EUR   576,380.83
  2025-06  orders  2,149  EUR   556,666.10

Revenue by segment at order date (v_revenue_by_segment, SCD2 join):
  sme      orders  4,863  EUR 2,053,994.27  (66.2%)
  premium  orders  2,001  EUR   627,521.18  (20.2%)
  retail   orders  5,523  EUR   421,392.82  (13.6%)
  total                   EUR 3,102,908.27

Same revenue grouped by CURRENT segment (what SCD1 would report):
  sme      EUR 2,032,559.05  (65.5%)
  premium  EUR   686,751.87  (22.1%)
  retail   EUR   383,597.35  (12.4%)
```

## What the numbers say

- **SCD1 would misstate segment revenue.** Grouping by the customer's
  *current* segment inflates premium revenue from EUR 627,521 (20.2%)
  to EUR 686,752 (22.1%) — a EUR 59k / 9.4% overstatement — because it
  re-attributes orders placed before customers were upgraded. The SCD2
  point-in-time join is what makes segment reporting defensible.
- **Incremental loads stay small.** After the initial load, batches
  carry only 360–370 customer rows while the dimension holds 2,720
  current customers; 498 customers (18%) have history versions.
- **Dirty data is accounted, not lost.** Of 7,064 rows in batch 3, 60
  were in-batch duplicates, 80 were corrections applied as updates, and
  40 were quarantined with reasons — every input row is explained by
  the audit log, and total revenue reconciles exactly against an
  independent recomputation from the raw source batches (unit tested).

## Limitations (stated honestly)

- Data is synthetic; segment/region are the only tracked attributes.
  Adding attributes is a hash-input change, not a redesign.
- Dimension changes are assumed to arrive in `updated_at` order
  (forward-only CDC). A retroactive correction to a closed version
  would need timeline splitting, which this demo deliberately leaves
  out; late-arriving *facts* are fully handled.
- SQLite stands in for a warehouse engine; the SQL (views, upserts,
  window-free SCD2 logic) ports directly to Postgres/BigQuery/Snowflake,
  where `MERGE` would replace the Python upsert loop at scale.

## Tests

15 unit tests cover SCD2 version closing, no-version-on-unchanged,
exactly-one-current-version, correction updates, in-batch dedupe,
quarantine reasons, late-order point-in-time resolution, watermark
rejection, full-pipeline idempotent replay, revenue reconciliation
against source truth, view totals, quarantine/update counts, audit log
and determinism:

```bash
python -m unittest discover -s tests -v   # Ran 15 tests ... OK
```

## Background

Built as part of a daily portfolio series applying data-engineering
techniques from financial services — incremental loading, dimensional
modelling and SQL reporting — in clean, tested Python.
