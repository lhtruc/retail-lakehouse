"""Run with a local Spark session; exercises the actual Gold transformations."""
import datetime
import os
import sys
import unittest
from pathlib import Path

from pyspark.sql import SparkSession

sys.path.insert(0, os.environ.get("GOLD_JOBS_DIR", str(Path(__file__).resolve().parents[1] / "jobs")))

from gold.visits_daily import build_visits
from gold.sales_daily import build_sales
from gold.promo_effect import build_promo


class GoldTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.appName("test-gold")
                     .config("spark.sql.shuffle.partitions", "2").getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")
        cls.month = "2016-07"
        cls.d1 = datetime.date(2016, 7, 1)
        cls.d2 = datetime.date(2016, 7, 2)
        cls.stores = cls.spark.createDataFrame(
            [(1, "Quito", "Pichincha", "A", 1)],
            "store_nbr int, city string, state string, store_type string, cluster int",
        )
        cls.items = cls.spark.createDataFrame(
            [(10, "GROCERY"), (11, "GROCERY"), (12, "DAIRY")], "item_nbr int, family string"
        )
        cls.sales = cls.spark.createDataFrame([
            (cls.d1, 1, 10, 10.5, "true"),
            (cls.d2, 1, 10, 5.0, "false"),
            (cls.d1, 1, 11, 2.5, "unknown"),
            (cls.d2, 1, 11, -1.5, "true"),
            (cls.d2, 1, 12, 0.0, "false"),
            (cls.d1, 1, 12, 4.0, "true"),
        ], "date date, store_nbr int, item_nbr int, unit_sales double, onpromotion string")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_visits_missing_and_calendar(self):
        tx = self.spark.createDataFrame([(self.d1, 1, 123, True)],
                                        "date date, store_nbr int, transactions int, is_anomaly boolean")
        calendar = self.spark.createDataFrame([
            (self.d1, 1, 5, False, False, False, False),
            (self.d2, 1, 6, True, False, True, False),
            (datetime.date(2016, 7, 3), 1, 7, True, False, False, False),
        ], "date date, store_nbr int, day_of_week int, is_weekend boolean, is_payday boolean, is_holiday boolean, is_event boolean")
        rows = {r.date: r for r in build_visits(tx, self.sales, self.stores, calendar, self.month).collect()}
        self.assertEqual(set(rows), {self.d1, self.d2})
        self.assertEqual(rows[self.d1].visits, 123)
        self.assertTrue(rows[self.d1].is_anomaly)
        self.assertFalse(rows[self.d1].is_missing)
        self.assertIsNone(rows[self.d2].visits)
        self.assertIsNone(rows[self.d2].is_anomaly)
        self.assertTrue(rows[self.d2].is_missing)
        self.assertTrue(rows[self.d2].is_holiday)

    def test_sales_fractional_returns_and_grain(self):
        rows = {(r.date, r.family): r for r in build_sales(
            self.sales, self.items, self.stores, self.month
        ).collect()}
        self.assertEqual(len(rows), 4)
        grocery2 = rows[(self.d2, "GROCERY")]
        self.assertAlmostEqual(grocery2.gross_units, 5.0)
        self.assertAlmostEqual(grocery2.returned_units, 1.5)
        self.assertAlmostEqual(grocery2.net_units, 3.5)
        self.assertEqual(grocery2.active_items, 1)
        self.assertEqual(sum(r.source_rows for r in rows.values()), 6)
        self.assertAlmostEqual(sum(r.net_units for r in rows.values()), 20.5)

    def test_promo_pair_unknown_return_and_zero_baseline(self):
        rows = {r.item_nbr: r for r in build_promo(
            self.sales, self.items, self.stores, self.month
        ).collect()}
        self.assertEqual(len(rows), 3)
        self.assertTrue(rows[10].is_comparable)
        self.assertAlmostEqual(rows[10].promo_uplift_pct, 110.0)
        self.assertEqual(rows[11].unknown_observations, 1)
        self.assertEqual(rows[11].return_rows, 1)
        self.assertEqual(rows[11].promo_observations, 0)
        self.assertFalse(rows[11].is_comparable)
        self.assertIsNone(rows[11].promo_uplift_pct)
        self.assertFalse(rows[12].is_comparable)
        self.assertIsNone(rows[12].promo_uplift_pct)
        for row in rows.values():
            self.assertEqual(row.source_rows, row.promo_observations + row.nonpromo_observations
                             + row.unknown_observations + row.return_rows)


if __name__ == "__main__":
    unittest.main()
