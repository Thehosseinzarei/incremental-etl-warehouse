"""Run the three 2025 source batches through the warehouse and report.

Usage:
    python main.py                 # 2,500 initial customers, seed 42
    python main.py --customers 5000 --seed 7
    python main.py --db output/warehouse.db   # keep the SQLite file
"""

from __future__ import annotations

import argparse
import json
import os
import time

from generate_data import generate_batches
from warehouse import Warehouse


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--customers", type=int, default=2500)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--db", default="output/warehouse.db")
    args = parser.parse_args()

    os.makedirs(os.path.dirname(args.db) or ".", exist_ok=True)
    if os.path.exists(args.db):
        os.remove(args.db)

    started = time.perf_counter()
    batches = generate_batches(seed=args.seed, initial_customers=args.customers)
    warehouse = Warehouse(args.db)

    print(f"Incremental ETL warehouse | seed {args.seed} | "
          f"initial customers {args.customers:,}")
    for batch in batches:
        stats = warehouse.load_batch(batch.load_date, batch.customers, batch.orders)
        print(
            f"load {stats.load_date}: customers in {stats.customers_in:,} "
            f"(new versions {stats.dim_new_versions:,}, unchanged {stats.dim_unchanged:,}) | "
            f"orders in {stats.orders_in:,} (inserted {stats.orders_inserted:,}, "
            f"updated {stats.orders_updated:,}, unchanged {stats.orders_unchanged:,}, "
            f"quarantined {stats.orders_quarantined:,})"
        )

    # Idempotency proof: replaying the last batch must change nothing.
    last = batches[-1]
    before = (
        warehouse.scalar("SELECT COUNT(*) FROM fact_orders"),
        warehouse.scalar("SELECT COUNT(*) FROM dim_customer"),
        warehouse.scalar("SELECT ROUND(SUM(amount_eur), 2) FROM fact_orders "
                         "WHERE status = 'completed'"),
    )
    replay = warehouse.load_batch(last.load_date, last.customers, last.orders)
    after = (
        warehouse.scalar("SELECT COUNT(*) FROM fact_orders"),
        warehouse.scalar("SELECT COUNT(*) FROM dim_customer"),
        warehouse.scalar("SELECT ROUND(SUM(amount_eur), 2) FROM fact_orders "
                         "WHERE status = 'completed'"),
    )
    print(f"replay {replay.load_date}: inserted {replay.orders_inserted}, "
          f"updated {replay.orders_updated}, new versions {replay.dim_new_versions} "
          f"-> idempotent: {before == after}")

    total_customers = warehouse.scalar(
        "SELECT COUNT(*) FROM dim_customer WHERE is_current = 1")
    dim_versions = warehouse.scalar("SELECT COUNT(*) FROM dim_customer")
    multi_version = warehouse.scalar(
        "SELECT COUNT(*) FROM (SELECT customer_id FROM dim_customer "
        "GROUP BY customer_id HAVING COUNT(*) > 1)")
    fact_rows = warehouse.scalar("SELECT COUNT(*) FROM fact_orders")
    quarantined = warehouse.scalar("SELECT COUNT(*) FROM quarantine_orders")
    print(f"\nWarehouse: {total_customers:,} current customers, {dim_versions:,} "
          f"dimension versions ({multi_version:,} customers changed at least once), "
          f"{fact_rows:,} fact orders, {quarantined:,} quarantined rows")

    print("\nMonthly completed revenue (v_monthly_revenue):")
    monthly = warehouse.query("SELECT * FROM v_monthly_revenue ORDER BY month")
    for row in monthly:
        print(f"  {row['month']}  orders {row['completed_orders']:>6,}  "
              f"EUR {row['revenue_eur']:>12,.2f}")

    print("\nRevenue by segment at order date (v_revenue_by_segment, SCD2 join):")
    by_segment = warehouse.query(
        "SELECT * FROM v_revenue_by_segment ORDER BY revenue_eur DESC")
    total_revenue = sum(row["revenue_eur"] for row in by_segment)
    for row in by_segment:
        share = 100.0 * row["revenue_eur"] / total_revenue
        print(f"  {row['segment']:<8} orders {row['completed_orders']:>6,}  "
              f"EUR {row['revenue_eur']:>12,.2f}  ({share:.1f}%)")
    print(f"  {'total':<8} {'':>13}  EUR {total_revenue:>12,.2f}")

    # Why SCD2 matters: the same revenue grouped by *current* segment.
    current_segment = warehouse.query(
        "SELECT d.segment, ROUND(SUM(f.amount_eur), 2) AS revenue_eur "
        "FROM fact_orders f "
        "JOIN dim_customer d ON d.customer_id = f.customer_id AND d.is_current = 1 "
        "WHERE f.status = 'completed' GROUP BY d.segment ORDER BY revenue_eur DESC")
    print("\nSame revenue grouped by CURRENT segment (what SCD1 would report):")
    for row in current_segment:
        share = 100.0 * row["revenue_eur"] / total_revenue
        print(f"  {row['segment']:<8} EUR {row['revenue_eur']:>12,.2f}  ({share:.1f}%)")

    report = {
        "seed": args.seed,
        "initial_customers": args.customers,
        "current_customers": total_customers,
        "dim_versions": dim_versions,
        "customers_with_history": multi_version,
        "fact_orders": fact_rows,
        "quarantined": quarantined,
        "idempotent_replay": before == after,
        "monthly_revenue": [dict(r) for r in monthly],
        "revenue_by_segment_at_order_date": [dict(r) for r in by_segment],
        "revenue_by_current_segment": [dict(r) for r in current_segment],
        "total_completed_revenue_eur": round(total_revenue, 2),
    }
    with open("output/report.json", "w", encoding="utf-8") as fh:
        json.dump(report, fh, indent=2)
    print(f"\nWrote output/report.json and {args.db} "
          f"in {time.perf_counter() - started:.2f}s")
    warehouse.close()


if __name__ == "__main__":
    main()
