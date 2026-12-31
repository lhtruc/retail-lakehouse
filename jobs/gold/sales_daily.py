"""Daily store x product-family sales, including fractional units and returns."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import functions as F
from common.spark_utils import get_spark
from gold._monthly import (
    assert_not_null, assert_unique, month_arg, sales_for_month,
    store_dimension, write_month,
)


def build_sales(sales, items, stores, month):
    aggregates = (
        sales.join(F.broadcast(items.select("item_nbr", "family")), "item_nbr", "left")
        .groupBy("date", "store_nbr", "family")
        .agg(
            F.sum(F.when(F.col("unit_sales") > 0, F.col("unit_sales")).otherwise(0.0)).alias("gross_units"),
            F.sum(F.when(F.col("unit_sales") < 0, -F.col("unit_sales")).otherwise(0.0)).alias("returned_units"),
            F.sum("unit_sales").alias("net_units"),
            F.countDistinct(F.when(F.col("unit_sales") > 0, F.col("item_nbr"))).alias("active_items"),
            F.count("*").alias("source_rows"),
        )
    )
    return (
        aggregates.join(F.broadcast(stores), "store_nbr", "left")
        .withColumn("month", F.lit(month))
        .select(
            "date", "store_nbr", "city", "state", "store_type", "cluster", "family",
            "gross_units", "returned_units", "net_units", "active_items", "source_rows", "month",
        )
    )


def main():
    month = month_arg("Build gold.sales_daily from Silver")
    spark = get_spark("gold-sales-daily", databases=("gold",))
    try:
        sales = sales_for_month(spark, month)
        items = spark.table("silver.items")
        stores = store_dimension(spark)
        assert_unique(items, ["item_nbr"], "silver.items")
        assert_unique(stores, ["store_nbr"], "silver.stores")
        result = build_sales(sales, items, stores, month)
        assert_not_null(result, ["family", "city", "state", "net_units"], "sales_daily")
        write_month(spark, result, "gold.sales_daily", month, ["date", "store_nbr", "family"])
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
