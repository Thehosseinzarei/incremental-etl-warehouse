"""Deterministic synthetic source data for the incremental ETL demo.

The source system emits three CDC-style batches during 2025.  Batch 1 is
the initial load; batches 2 and 3 contain only changed/new customers plus
new orders.  Batch 3 also contains the messy rows a real pipeline must
survive: late-arriving orders dated months earlier, corrections to
orders already loaded, exact duplicates inside the batch, and invalid
rows that belong in quarantine (non-positive amounts, unknown customer).
"""

from __future__ import annotations

import random
from dataclasses import dataclass, field
from datetime import date, timedelta

SEGMENTS = ("retail", "sme", "premium")
SEGMENT_WEIGHTS = (0.70, 0.20, 0.10)
REGIONS = ("Uusimaa", "Pirkanmaa", "North Karelia", "Ostrobothnia", "Lapland")
REGION_WEIGHTS = (0.42, 0.20, 0.16, 0.12, 0.10)

# Mean orders per customer per month and mean order value (EUR) by segment.
ORDER_RATE = {"retail": 0.55, "sme": 1.60, "premium": 1.10}
ORDER_VALUE = {"retail": 65.0, "sme": 420.0, "premium": 310.0}


@dataclass
class Batch:
    load_date: date
    customers: list[dict] = field(default_factory=list)
    orders: list[dict] = field(default_factory=list)


def _customer(rng: random.Random, customer_id: int, updated_at: date) -> dict:
    return {
        "customer_id": customer_id,
        "segment": rng.choices(SEGMENTS, SEGMENT_WEIGHTS)[0],
        "region": rng.choices(REGIONS, REGION_WEIGHTS)[0],
        "status": "active",
        "updated_at": updated_at.isoformat(),
    }


def _orders_for_month(
    rng: random.Random,
    customers: dict[int, dict],
    year: int,
    month: int,
    next_order_id: int,
) -> tuple[list[dict], int]:
    """Orders for one month from customers active and joined by then."""
    orders: list[dict] = []
    month_start = date(year, month, 1)
    month_end = date(year + (month == 12), month % 12 + 1, 1) - timedelta(days=1)
    for cust in customers.values():
        if cust["status"] != "active":
            continue
        if date.fromisoformat(cust["updated_at"]) > month_end and cust.get("joined"):
            continue
        joined = cust.get("joined")
        if joined and joined > month_end:
            continue
        rate = ORDER_RATE[cust["segment"]]
        # Poisson-ish count via Knuth's algorithm (rate < 2, so cheap).
        count, p, limit = 0, 1.0, pow(2.718281828, -rate)
        while True:
            p *= rng.random()
            if p <= limit:
                break
            count += 1
        for _ in range(count):
            day = rng.randint(1, month_end.day)
            order_date = date(year, month, day)
            if joined and order_date < joined:
                order_date = joined
            amount = max(4.0, rng.gauss(ORDER_VALUE[cust["segment"]],
                                         ORDER_VALUE[cust["segment"]] * 0.55))
            status = "completed"
            roll = rng.random()
            if roll < 0.03:
                status = "cancelled"
            elif roll < 0.045:
                status = "refunded"
            orders.append({
                "order_id": next_order_id,
                "customer_id": cust["customer_id"],
                "order_date": order_date.isoformat(),
                "amount_eur": round(amount, 2),
                "status": status,
                "updated_at": order_date.isoformat(),
            })
            next_order_id += 1
    return orders, next_order_id


def _evolve_customers(
    rng: random.Random,
    customers: dict[int, dict],
    start: date,
    end: date,
    n_segment_changes: int,
    n_new: int,
    n_inactivate: int,
    next_customer_id: int,
) -> tuple[list[dict], int]:
    """Apply customer changes inside [start, end]; return the CDC rows."""
    span = (end - start).days
    changes: list[dict] = []
    active_ids = [cid for cid, c in customers.items() if c["status"] == "active"]
    rng.shuffle(active_ids)

    for cid in active_ids[:n_segment_changes]:
        cust = dict(customers[cid])
        others = [s for s in SEGMENTS if s != cust["segment"]]
        cust["segment"] = rng.choice(others)
        if rng.random() < 0.25:  # some also move region
            cust["region"] = rng.choice([r for r in REGIONS if r != cust["region"]])
        cust["updated_at"] = (start + timedelta(days=rng.randint(0, span))).isoformat()
        customers[cid] = cust
        changes.append({k: v for k, v in cust.items() if k != "joined"})

    for cid in active_ids[n_segment_changes:n_segment_changes + n_inactivate]:
        cust = dict(customers[cid])
        cust["status"] = "inactive"
        cust["updated_at"] = (start + timedelta(days=rng.randint(0, span))).isoformat()
        customers[cid] = cust
        changes.append({k: v for k, v in cust.items() if k != "joined"})

    for _ in range(n_new):
        joined = start + timedelta(days=rng.randint(0, span))
        cust = _customer(rng, next_customer_id, joined)
        cust["joined"] = joined
        customers[next_customer_id] = cust
        changes.append({k: v for k, v in cust.items() if k != "joined"})
        next_customer_id += 1

    changes.sort(key=lambda c: (c["updated_at"], c["customer_id"]))
    return changes, next_customer_id


def generate_batches(seed: int = 42, initial_customers: int = 2500) -> list[Batch]:
    rng = random.Random(seed)
    customers: dict[int, dict] = {}
    for cid in range(1, initial_customers + 1):
        cust = _customer(rng, cid, date(2025, 1, 1))
        cust["joined"] = date(2025, 1, 1)
        customers[cid] = cust
    next_customer_id = initial_customers + 1
    next_order_id = 1

    # Batch 1: initial load, January orders.
    jan_orders, next_order_id = _orders_for_month(rng, customers, 2025, 1, next_order_id)
    batch1 = Batch(
        load_date=date(2025, 2, 1),
        customers=[{k: v for k, v in c.items() if k != "joined"}
                   for c in customers.values()],
        orders=jan_orders,
    )
    all_orders = list(jan_orders)

    # Batch 2: Feb-Mar customer changes and orders.  Orders are generated
    # from the post-change customer state; that is a deliberate
    # simplification of the generator, not of the warehouse.
    changes2, next_customer_id = _evolve_customers(
        rng, customers, date(2025, 2, 1), date(2025, 3, 31),
        n_segment_changes=180, n_new=120, n_inactivate=60,
        next_customer_id=next_customer_id)
    orders2: list[dict] = []
    for month in (2, 3):
        month_orders, next_order_id = _orders_for_month(
            rng, customers, 2025, month, next_order_id)
        orders2 += month_orders
    batch2 = Batch(load_date=date(2025, 4, 1), customers=changes2, orders=orders2)
    all_orders += orders2

    # Batch 3: Apr-Jun changes and orders, plus the messy rows.
    changes3, next_customer_id = _evolve_customers(
        rng, customers, date(2025, 4, 1), date(2025, 6, 30),
        n_segment_changes=200, n_new=100, n_inactivate=70,
        next_customer_id=next_customer_id)
    orders3: list[dict] = []
    for month in (4, 5, 6):
        month_orders, next_order_id = _orders_for_month(
            rng, customers, 2025, month, next_order_id)
        orders3 += month_orders

    # Late-arriving orders dated Jan-Mar, only reaching the source now.
    active = [c for c in customers.values() if c["status"] == "active"]
    for _ in range(300):
        cust = rng.choice(active)
        order_date = date(2025, rng.randint(1, 3), rng.randint(1, 28))
        orders3.append({
            "order_id": next_order_id,
            "customer_id": cust["customer_id"],
            "order_date": order_date.isoformat(),
            "amount_eur": round(max(4.0, rng.gauss(
                ORDER_VALUE[cust["segment"]], ORDER_VALUE[cust["segment"]] * 0.55)), 2),
            "status": "completed",
            "updated_at": "2025-06-28",
        })
        next_order_id += 1

    # Corrections to orders loaded in earlier batches.
    for original in rng.sample(all_orders, 80):
        corrected = dict(original)
        corrected["amount_eur"] = round(original["amount_eur"] * rng.uniform(0.7, 1.3), 2)
        if rng.random() < 0.3:
            corrected["status"] = "refunded"
        corrected["updated_at"] = "2025-06-29"
        orders3.append(corrected)

    # Exact duplicates inside the batch, and invalid rows for quarantine.
    orders3 += [dict(o) for o in rng.sample(orders3, 60)]
    for i in range(25):
        orders3.append({
            "order_id": next_order_id + i,
            "customer_id": rng.choice(active)["customer_id"],
            "order_date": "2025-06-15",
            "amount_eur": round(-rng.uniform(1, 200), 2),
            "status": "completed",
            "updated_at": "2025-06-30",
        })
    for i in range(15):
        orders3.append({
            "order_id": next_order_id + 100 + i,
            "customer_id": 999_000 + i,  # never existed in the source
            "order_date": "2025-06-16",
            "amount_eur": 99.99,
            "status": "completed",
            "updated_at": "2025-06-30",
        })

    rng.shuffle(orders3)
    batch3 = Batch(load_date=date(2025, 7, 1), customers=changes3, orders=orders3)
    return [batch1, batch2, batch3]
