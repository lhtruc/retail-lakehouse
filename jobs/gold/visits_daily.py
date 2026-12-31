"""Daily receipt counts as a proxy for visits; retain known missing store-days."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import functions as F
from common.spark_utils import get_spark
from gold._monthly import (
    assert_not_null, assert_unique, month_arg, sales_for_month,
    store_dimension, write_month,
)


def build_visits(transactions, sales_days, stores, calendar, month):
    """Include observed receipts or sales evidence, not unenrolled/future store-days."""
    keys = ["date", "store_nbr"]
    tx = transactions.select(
        *keys, F.col("transactions").cast("bigint").alias("visits"), "is_anomaly"
    )
    observed_days = tx.select(*keys).unionByName(sales_days.select(*keys)).distinct()
    return (
        observed_days.join(tx, keys, "left")
        .join(F.broadcast(stores), "store_nbr", "left")
        .join(calendar, keys, "left")
        .withColumn("is_missing", F.col("visits").isNull())
        .withColumn("month", F.lit(month))
        .select(
            "date", "store_nbr", "city", "state", "store_type", "cluster", "visits",
            "is_missing", "is_anomaly", "day_of_week", "is_weekend", "is_payday",
            "is_holiday", "is_event", "month",
        )
    )


def main():
    month = month_arg("Build gold.visits_daily from Silver")
    spark = get_spark("gold-visits-daily", databases=("gold",))
    try:
        tx = (
            spark.table("silver.transactions")
            .filter(F.date_format("date", "yyyy-MM") == month)
            .select("date", "store_nbr", "transactions", "is_anomaly")
        )
        assert_unique(tx, ["date", "store_nbr"], "silver.transactions")
        sales_days = tx.select("date", "store_nbr").limit(0)
        if spark.catalog.tableExists("silver.sales"):
            sales_days = sales_for_month(spark, month).select("date", "store_nbr").distinct()
            if not sales_days.limit(1).count():
                print("[WARN] No sales evidence for this month; missing visits may be undercounted.")
        else:
            print("[WARN] silver.sales unavailable; rerun after Silver sales is loaded.")

        stores = store_dimension(spark)
        calendar = spark.table("silver.store_calendar").filter(
            F.date_format("date", "yyyy-MM") == month
        ).select(
            "date", "store_nbr", "day_of_week", "is_weekend", "is_payday",
            "is_holiday", "is_event",
        )
        assert_unique(stores, ["store_nbr"], "silver.stores")
        assert_unique(calendar, ["date", "store_nbr"], "silver.store_calendar")
        result = build_visits(tx, sales_days, stores, calendar, month)
        assert_not_null(result, ["city", "state", "day_of_week", "is_holiday"], "visits_daily")
        write_month(spark, result, "gold.visits_daily", month, ["date", "store_nbr"])
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
