"""Incremental ETL into a small star-schema warehouse (SQLite).

Design choices, each enforced by a test:

- ``dim_customer`` is a Slowly Changing Dimension Type 2: a segment,
  region or status change closes the current row (``effective_to`` =
  day before the change) and inserts a new version.  History is never
  overwritten, so revenue can be attributed to the segment the customer
  belonged to *on the order date*, not the segment they are in today.
- ``fact_orders`` is loaded by upsert on the natural key ``order_id``:
  new orders insert, corrections update in place, unchanged rows are
  counted and skipped.  Re-running a batch is therefore idempotent.
- Each fact row stores the ``customer_sk`` of the dimension version that
  was effective on its order date (point-in-time resolution), including
  late-arriving orders dated before a segment change.
- Invalid orders (non-positive amount, unknown customer) go to
  ``quarantine_orders`` with a reason instead of failing the load or
  silently disappearing.
- A watermark records the last load date; batches older than the
  watermark are rejected, replaying the watermark batch is a no-op.
- Every load writes an audit row to ``etl_run_log`` with in / loaded /
  updated / unchanged / quarantined counts.
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
from dataclasses import dataclass
from datetime import date, timedelta

SCHEMA = """
CREATE TABLE IF NOT EXISTS dim_customer (
    customer_sk    INTEGER PRIMARY KEY AUTOINCREMENT,
    customer_id    INTEGER NOT NULL,
    segment        TEXT NOT NULL,
    region         TEXT NOT NULL,
    status         TEXT NOT NULL,
    row_hash       TEXT NOT NULL,
    effective_from TEXT NOT NULL,
    effective_to   TEXT,
    is_current     INTEGER NOT NULL DEFAULT 1
);
CREATE INDEX IF NOT EXISTS idx_dim_customer_id
    ON dim_customer (customer_id, effective_from);

CREATE TABLE IF NOT EXISTS fact_orders (
    order_id    INTEGER PRIMARY KEY,
    customer_id INTEGER NOT NULL,
    customer_sk INTEGER NOT NULL REFERENCES dim_customer (customer_sk),
    order_date  TEXT NOT NULL,
    amount_eur  REAL NOT NULL,
    status      TEXT NOT NULL,
    row_hash    TEXT NOT NULL,
    updated_at  TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_fact_order_date ON fact_orders (order_date);

CREATE TABLE IF NOT EXISTS quarantine_orders (
    order_id   INTEGER NOT NULL,
    reason     TEXT NOT NULL,
    payload    TEXT NOT NULL,
    load_date  TEXT NOT NULL,
    PRIMARY KEY (order_id, load_date)
);

CREATE TABLE IF NOT EXISTS etl_watermark (
    source         TEXT PRIMARY KEY,
    last_load_date TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS etl_run_log (
    run_id            INTEGER PRIMARY KEY AUTOINCREMENT,
    load_date         TEXT NOT NULL,
    customers_in      INTEGER NOT NULL,
    dim_new_versions  INTEGER NOT NULL,
    dim_unchanged     INTEGER NOT NULL,
    orders_in         INTEGER NOT NULL,
    orders_inserted   INTEGER NOT NULL,
    orders_updated    INTEGER NOT NULL,
    orders_unchanged  INTEGER NOT NULL,
    orders_quarantined INTEGER NOT NULL
);

CREATE VIEW IF NOT EXISTS v_monthly_revenue AS
SELECT substr(order_date, 1, 7) AS month,
       COUNT(*)                 AS completed_orders,
       ROUND(SUM(amount_eur), 2) AS revenue_eur
FROM fact_orders
WHERE status = 'completed'
GROUP BY month;

CREATE VIEW IF NOT EXISTS v_revenue_by_segment AS
SELECT d.segment,
       COUNT(*)                  AS completed_orders,
       ROUND(SUM(f.amount_eur), 2) AS revenue_eur
FROM fact_orders f
JOIN dim_customer d ON d.customer_sk = f.customer_sk
WHERE f.status = 'completed'
GROUP BY d.segment;

CREATE VIEW IF NOT EXISTS v_current_customers AS
SELECT segment, region, status, COUNT(*) AS customers
FROM dim_customer
WHERE is_current = 1
GROUP BY segment, region, status;
"""


@dataclass
class LoadStats:
    load_date: str
    customers_in: int = 0
    dim_new_versions: int = 0
    dim_unchanged: int = 0
    orders_in: int = 0
    orders_inserted: int = 0
    orders_updated: int = 0
    orders_unchanged: int = 0
    orders_quarantined: int = 0


def _hash(*parts: object) -> str:
    return hashlib.sha256("|".join(str(p) for p in parts).encode()).hexdigest()


def customer_hash(c: dict) -> str:
    return _hash(c["segment"], c["region"], c["status"])


def order_hash(o: dict) -> str:
    return _hash(o["customer_id"], o["order_date"], o["amount_eur"], o["status"])


class Warehouse:
    def __init__(self, path: str = ":memory:") -> None:
        self.conn = sqlite3.connect(path)
        self.conn.row_factory = sqlite3.Row
        self.conn.executescript(SCHEMA)

    def close(self) -> None:
        self.conn.close()

    # -- dimension ------------------------------------------------------
    def _load_customers(self, customers: list[dict], stats: LoadStats) -> None:
        for cust in sorted(customers, key=lambda c: (c["updated_at"], c["customer_id"])):
            stats.customers_in += 1
            new_hash = customer_hash(cust)
            current = self.conn.execute(
                "SELECT customer_sk, row_hash, effective_from FROM dim_customer "
                "WHERE customer_id = ? AND is_current = 1",
                (cust["customer_id"],),
            ).fetchone()
            if current is not None and current["row_hash"] == new_hash:
                stats.dim_unchanged += 1
                continue
            if current is not None:
                if cust["updated_at"] <= current["effective_from"]:
                    # Same-day or out-of-order change to the open version:
                    # replace its attributes instead of creating a
                    # zero-length version.
                    self.conn.execute(
                        "UPDATE dim_customer SET segment = ?, region = ?, "
                        "status = ?, row_hash = ? WHERE customer_sk = ?",
                        (cust["segment"], cust["region"], cust["status"],
                         new_hash, current["customer_sk"]),
                    )
                    stats.dim_unchanged += 1
                    continue
                day_before = (date.fromisoformat(cust["updated_at"])
                              - timedelta(days=1)).isoformat()
                self.conn.execute(
                    "UPDATE dim_customer SET effective_to = ?, is_current = 0 "
                    "WHERE customer_sk = ?",
                    (day_before, current["customer_sk"]),
                )
            self.conn.execute(
                "INSERT INTO dim_customer (customer_id, segment, region, status, "
                "row_hash, effective_from, effective_to, is_current) "
                "VALUES (?, ?, ?, ?, ?, ?, NULL, 1)",
                (cust["customer_id"], cust["segment"], cust["region"],
                 cust["status"], new_hash, cust["updated_at"]),
            )
            stats.dim_new_versions += 1

    def _resolve_customer_sk(self, customer_id: int, order_date: str) -> int | None:
        """Dimension version effective on the order date.

        Falls back to the earliest version when an order predates the
        first known version (e.g. ordered the week the customer joined,
        before the first CDC row), and to the current version for dates
        after the last change.
        """
        row = self.conn.execute(
            "SELECT customer_sk FROM dim_customer WHERE customer_id = ? "
            "AND effective_from <= ? "
            "AND (effective_to IS NULL OR effective_to >= ?) "
            "ORDER BY effective_from DESC LIMIT 1",
            (customer_id, order_date, order_date),
        ).fetchone()
        if row is not None:
            return row["customer_sk"]
        row = self.conn.execute(
            "SELECT customer_sk FROM dim_customer WHERE customer_id = ? "
            "ORDER BY effective_from ASC LIMIT 1",
            (customer_id,),
        ).fetchone()
        return row["customer_sk"] if row is not None else None

    # -- facts ----------------------------------------------------------
    def _load_orders(self, orders: list[dict], stats: LoadStats) -> None:
        # Dedupe inside the batch first: keep the newest updated_at per
        # order_id, so exact duplicates and in-batch corrections load once.
        deduped: dict[int, dict] = {}
        for order in orders:
            stats.orders_in += 1
            existing = deduped.get(order["order_id"])
            if existing is None or order["updated_at"] >= existing["updated_at"]:
                deduped[order["order_id"]] = order

        for order in deduped.values():
            reason = None
            if order["amount_eur"] <= 0:
                reason = "non_positive_amount"
            customer_sk = None
            if reason is None:
                customer_sk = self._resolve_customer_sk(
                    order["customer_id"], order["order_date"])
                if customer_sk is None:
                    reason = "unknown_customer"
            if reason is not None:
                self.conn.execute(
                    "INSERT OR REPLACE INTO quarantine_orders "
                    "(order_id, reason, payload, load_date) VALUES (?, ?, ?, ?)",
                    (order["order_id"], reason,
                     json.dumps(order, sort_keys=True), stats.load_date),
                )
                stats.orders_quarantined += 1
                continue

            new_hash = order_hash(order)
            current = self.conn.execute(
                "SELECT row_hash FROM fact_orders WHERE order_id = ?",
                (order["order_id"],),
            ).fetchone()
            if current is not None and current["row_hash"] == new_hash:
                stats.orders_unchanged += 1
                continue
            if current is None:
                self.conn.execute(
                    "INSERT INTO fact_orders (order_id, customer_id, customer_sk, "
                    "order_date, amount_eur, status, row_hash, updated_at) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    (order["order_id"], order["customer_id"], customer_sk,
                     order["order_date"], order["amount_eur"], order["status"],
                     new_hash, order["updated_at"]),
                )
                stats.orders_inserted += 1
            else:
                self.conn.execute(
                    "UPDATE fact_orders SET customer_id = ?, customer_sk = ?, "
                    "order_date = ?, amount_eur = ?, status = ?, row_hash = ?, "
                    "updated_at = ? WHERE order_id = ?",
                    (order["customer_id"], customer_sk, order["order_date"],
                     order["amount_eur"], order["status"], new_hash,
                     order["updated_at"], order["order_id"]),
                )
                stats.orders_updated += 1

    # -- orchestration --------------------------------------------------
    def load_batch(self, load_date: date, customers: list[dict],
                   orders: list[dict]) -> LoadStats:
        load_date_str = load_date.isoformat()
        watermark = self.conn.execute(
            "SELECT last_load_date FROM etl_watermark WHERE source = 'orders'"
        ).fetchone()
        if watermark is not None and load_date_str < watermark["last_load_date"]:
            raise ValueError(
                f"batch {load_date_str} is older than watermark "
                f"{watermark['last_load_date']}; refusing out-of-order load")

        stats = LoadStats(load_date=load_date_str)
        with self.conn:  # one transaction per batch: all or nothing
            self._load_customers(customers, stats)
            self._load_orders(orders, stats)
            self.conn.execute(
                "INSERT INTO etl_watermark (source, last_load_date) VALUES ('orders', ?) "
                "ON CONFLICT(source) DO UPDATE SET last_load_date = excluded.last_load_date",
                (load_date_str,),
            )
            self.conn.execute(
                "INSERT INTO etl_run_log (load_date, customers_in, dim_new_versions, "
                "dim_unchanged, orders_in, orders_inserted, orders_updated, "
                "orders_unchanged, orders_quarantined) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (stats.load_date, stats.customers_in, stats.dim_new_versions,
                 stats.dim_unchanged, stats.orders_in, stats.orders_inserted,
                 stats.orders_updated, stats.orders_unchanged,
                 stats.orders_quarantined),
            )
        return stats

    # -- reporting ------------------------------------------------------
    def query(self, sql: str, params: tuple = ()) -> list[sqlite3.Row]:
        return self.conn.execute(sql, params).fetchall()

    def scalar(self, sql: str, params: tuple = ()):
        row = self.conn.execute(sql, params).fetchone()
        return row[0] if row is not None else None
