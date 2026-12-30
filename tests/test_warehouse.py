import unittest
from datetime import date

from generate_data import generate_batches
from warehouse import Warehouse


def cust(cid, segment="retail", region="Uusimaa", status="active",
         updated_at="2025-01-01"):
    return {"customer_id": cid, "segment": segment, "region": region,
            "status": status, "updated_at": updated_at}


def order(oid, cid=1, order_date="2025-01-15", amount=100.0,
          status="completed", updated_at="2025-01-15"):
    return {"order_id": oid, "customer_id": cid, "order_date": order_date,
            "amount_eur": amount, "status": status, "updated_at": updated_at}


class TestDimensionScd2(unittest.TestCase):
    def setUp(self):
        self.wh = Warehouse()

    def tearDown(self):
        self.wh.close()

    def test_change_creates_new_version_and_closes_old(self):
        self.wh.load_batch(date(2025, 2, 1), [cust(1)], [])
        self.wh.load_batch(date(2025, 4, 1),
                           [cust(1, segment="premium", updated_at="2025-03-10")], [])
        rows = self.wh.query(
            "SELECT segment, effective_from, effective_to, is_current "
            "FROM dim_customer ORDER BY effective_from")
        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0]["segment"], "retail")
        self.assertEqual(rows[0]["effective_to"], "2025-03-09")
        self.assertEqual(rows[0]["is_current"], 0)
        self.assertEqual(rows[1]["segment"], "premium")
        self.assertEqual(rows[1]["effective_from"], "2025-03-10")
        self.assertIsNone(rows[1]["effective_to"])
        self.assertEqual(rows[1]["is_current"], 1)

    def test_unchanged_customer_creates_no_version(self):
        self.wh.load_batch(date(2025, 2, 1), [cust(1)], [])
        stats = self.wh.load_batch(date(2025, 4, 1),
                                   [cust(1, updated_at="2025-03-01")], [])
        self.assertEqual(stats.dim_new_versions, 0)
        self.assertEqual(stats.dim_unchanged, 1)
        self.assertEqual(self.wh.scalar("SELECT COUNT(*) FROM dim_customer"), 1)

    def test_exactly_one_current_version_per_customer(self):
        batches = generate_batches(seed=42, initial_customers=300)
        for batch in batches:
            self.wh.load_batch(batch.load_date, batch.customers, batch.orders)
        bad = self.wh.scalar(
            "SELECT COUNT(*) FROM (SELECT customer_id FROM dim_customer "
            "WHERE is_current = 1 GROUP BY customer_id HAVING COUNT(*) != 1)")
        self.assertEqual(bad, 0)
        current = self.wh.scalar(
            "SELECT COUNT(*) FROM dim_customer WHERE is_current = 1")
        distinct = self.wh.scalar(
            "SELECT COUNT(DISTINCT customer_id) FROM dim_customer")
        self.assertEqual(current, distinct)


class TestFactLoading(unittest.TestCase):
    def setUp(self):
        self.wh = Warehouse()
        self.wh.load_batch(date(2025, 2, 1), [cust(1), cust(2)], [order(1)])

    def tearDown(self):
        self.wh.close()

    def test_correction_updates_in_place(self):
        stats = self.wh.load_batch(
            date(2025, 4, 1), [],
            [order(1, amount=80.0, status="refunded", updated_at="2025-03-20")])
        self.assertEqual(stats.orders_updated, 1)
        self.assertEqual(stats.orders_inserted, 0)
        row = self.wh.query("SELECT amount_eur, status FROM fact_orders")[0]
        self.assertEqual((row["amount_eur"], row["status"]), (80.0, "refunded"))
        self.assertEqual(self.wh.scalar("SELECT COUNT(*) FROM fact_orders"), 1)

    def test_duplicates_inside_batch_load_once(self):
        stats = self.wh.load_batch(date(2025, 4, 1), [],
                                   [order(2), order(2), order(2)])
        self.assertEqual(stats.orders_in, 3)
        self.assertEqual(stats.orders_inserted, 1)

    def test_invalid_orders_are_quarantined_with_reason(self):
        stats = self.wh.load_batch(
            date(2025, 4, 1), [],
            [order(3, amount=-5.0), order(4, cid=999), order(5)])
        self.assertEqual(stats.orders_quarantined, 2)
        self.assertEqual(stats.orders_inserted, 1)
        reasons = {r["order_id"]: r["reason"] for r in
                   self.wh.query("SELECT order_id, reason FROM quarantine_orders")}
        self.assertEqual(reasons, {3: "non_positive_amount", 4: "unknown_customer"})

    def test_late_order_resolves_to_segment_at_order_date(self):
        # Customer moves retail -> premium on 2025-03-10. A late order
        # dated January must still be attributed to retail.
        self.wh.load_batch(date(2025, 4, 1),
                           [cust(1, segment="premium", updated_at="2025-03-10")], [])
        self.wh.load_batch(date(2025, 7, 1), [],
                           [order(10, order_date="2025-01-20", amount=50.0,
                                  updated_at="2025-06-28"),
                            order(11, order_date="2025-05-20", amount=70.0,
                                  updated_at="2025-05-20")])
        segments = {r["order_id"]: r["segment"] for r in self.wh.query(
            "SELECT f.order_id, d.segment FROM fact_orders f "
            "JOIN dim_customer d ON d.customer_sk = f.customer_sk")}
        self.assertEqual(segments[10], "retail")
        self.assertEqual(segments[11], "premium")

    def test_batch_older_than_watermark_is_rejected(self):
        with self.assertRaises(ValueError):
            self.wh.load_batch(date(2025, 1, 15), [], [])


class TestFullPipeline(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.batches = generate_batches(seed=42, initial_customers=2500)
        cls.wh = Warehouse()
        cls.stats = [cls.wh.load_batch(b.load_date, b.customers, b.orders)
                     for b in cls.batches]

    @classmethod
    def tearDownClass(cls):
        cls.wh.close()

    def test_replay_is_idempotent(self):
        wh = Warehouse()
        for batch in self.batches:
            wh.load_batch(batch.load_date, batch.customers, batch.orders)
        snapshot = lambda: (
            wh.scalar("SELECT COUNT(*) FROM fact_orders"),
            wh.scalar("SELECT COUNT(*) FROM dim_customer"),
            wh.scalar("SELECT ROUND(SUM(amount_eur), 2) FROM fact_orders"),
        )
        before = snapshot()
        last = self.batches[-1]
        replay = wh.load_batch(last.load_date, last.customers, last.orders)
        self.assertEqual(replay.orders_inserted, 0)
        self.assertEqual(replay.orders_updated, 0)
        self.assertEqual(replay.dim_new_versions, 0)
        self.assertEqual(snapshot(), before)
        wh.close()

    def test_revenue_reconciles_with_source_truth(self):
        # Independent recomputation from the raw batches: dedupe by
        # order_id keeping the newest updated_at, drop invalid rows,
        # sum completed orders. Must match the warehouse exactly.
        final: dict[int, dict] = {}
        known_customers = set()
        for batch in self.batches:
            known_customers.update(c["customer_id"] for c in batch.customers)
            for o in batch.orders:
                prev = final.get(o["order_id"])
                if prev is None or o["updated_at"] >= prev["updated_at"]:
                    final[o["order_id"]] = o
        expected = round(sum(
            o["amount_eur"] for o in final.values()
            if o["status"] == "completed" and o["amount_eur"] > 0
            and o["customer_id"] in known_customers), 2)
        actual = self.wh.scalar(
            "SELECT ROUND(SUM(amount_eur), 2) FROM fact_orders "
            "WHERE status = 'completed'")
        self.assertEqual(actual, expected)

    def test_segment_view_sums_to_total_revenue(self):
        total = self.wh.scalar(
            "SELECT ROUND(SUM(amount_eur), 2) FROM fact_orders "
            "WHERE status = 'completed'")
        by_segment = self.wh.scalar(
            "SELECT ROUND(SUM(revenue_eur), 2) FROM v_revenue_by_segment")
        monthly = self.wh.scalar(
            "SELECT ROUND(SUM(revenue_eur), 2) FROM v_monthly_revenue")
        self.assertEqual(by_segment, total)
        self.assertEqual(monthly, total)

    def test_quarantine_counts_match_generated_dirty_rows(self):
        # Generator injects 25 non-positive and 15 unknown-customer rows.
        self.assertEqual(self.stats[2].orders_quarantined, 40)
        self.assertEqual(
            self.wh.scalar("SELECT COUNT(*) FROM quarantine_orders"), 40)

    def test_corrections_were_applied_as_updates(self):
        self.assertEqual(self.stats[2].orders_updated, 80)

    def test_run_log_and_watermark(self):
        self.assertEqual(self.wh.scalar("SELECT COUNT(*) FROM etl_run_log"), 3)
        self.assertEqual(
            self.wh.scalar("SELECT last_load_date FROM etl_watermark "
                           "WHERE source = 'orders'"), "2025-07-01")

    def test_deterministic_generation(self):
        again = generate_batches(seed=42, initial_customers=2500)
        self.assertEqual(
            [len(b.orders) for b in again],
            [len(b.orders) for b in self.batches])
        self.assertEqual(again[2].orders[0], self.batches[2].orders[0])


if __name__ == "__main__":
    unittest.main()
