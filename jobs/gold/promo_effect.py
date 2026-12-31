"""Within-month promotion comparison for the same store and item."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import functions as F
from common.spark_utils import get_spark
from gold._monthly import (
    assert_not_null, assert_unique, month_arg, sales_for_month,
    store_dimension, write_month,
)


def build_promo(sales, items, stores, month):
    # Negative units are returns, not forward sales. Explicit observed zero allowed;
    # missing rows are not assumed to represent zero sales.
    eligible = F.col("unit_sales") >= 0
    measures = []
    for state, prefix in (("true", "promo"), ("false", "nonpromo"), ("unknown", "unknown")):
        match = eligible & (F.col("onpromotion") == state)
        measures.extend((
            F.sum(F.when(match, F.col("unit_sales")).otherwise(0.0)).alias(f"{prefix}_units"),
            F.sum(F.when(match, 1).otherwise(0)).cast("bigint").alias(f"{prefix}_observations"),
        ))
    aggregates = (
        sales.groupBy("store_nbr", "item_nbr")
        .agg(
            *measures,
            F.sum(F.when(F.col("unit_sales") < 0, 1).otherwise(0)).cast("bigint").alias("return_rows"),
            F.count("*").alias("source_rows"),
        )
        .withColumn(
            "avg_promo_units",
            F.when(F.col("promo_observations") > 0, F.col("promo_units") / F.col("promo_observations")),
        )
        .withColumn(
            "avg_nonpromo_units",
            F.when(F.col("nonpromo_observations") > 0, F.col("nonpromo_units") / F.col("nonpromo_observations")),
        )
        .withColumn(
            "is_comparable",
            (F.col("promo_observations") > 0)
            & (F.col("nonpromo_observations") > 0)
            & (F.col("nonpromo_units") > 0),
        )
        .withColumn(
            "promo_uplift_pct",
            F.when(
                F.col("is_comparable"),
                100.0 * (F.col("avg_promo_units") - F.col("avg_nonpromo_units")) / F.col("avg_nonpromo_units"),
            ),
        )
    )
    return (
        aggregates.join(F.broadcast(items.select("item_nbr", "family")), "item_nbr", "left")
        .join(F.broadcast(stores), "store_nbr", "left")
        .withColumn("month", F.lit(month))
        .withColumn("date", F.to_date(F.concat(F.col("month"), F.lit("-01"))))
        .select(
            "date", "store_nbr", "city", "state", "store_type", "cluster", "item_nbr", "family",
            "promo_units", "nonpromo_units", "unknown_units", "promo_observations",
            "nonpromo_observations", "unknown_observations", "return_rows", "source_rows",
            "avg_promo_units", "avg_nonpromo_units", "is_comparable", "promo_uplift_pct", "month",
        )
    )


def main():
    month = month_arg("Build gold.promo_effect from Silver")
    spark = get_spark("gold-promo-effect", databases=("gold",))
    try:
        sales = sales_for_month(spark, month)
        invalid = sales.filter(
            F.col("onpromotion").isNull() | (~F.col("onpromotion").isin("true", "false", "unknown"))
        )
        if invalid.limit(1).count():
            raise ValueError("silver.sales contains invalid onpromotion status")
        items = spark.table("silver.items")
        stores = store_dimension(spark)
        assert_unique(items, ["item_nbr"], "silver.items")
        assert_unique(stores, ["store_nbr"], "silver.stores")
        result = build_promo(sales, items, stores, month)
        assert_not_null(result, ["family", "city", "state", "is_comparable"], "promo_effect")
        write_month(spark, result, "gold.promo_effect", month, ["store_nbr", "item_nbr"])
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
