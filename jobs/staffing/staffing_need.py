import argparse
import datetime
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import functions as F
from common.spark_utils import get_spark


def main() -> None:
    parser = argparse.ArgumentParser(description="Compute hourly staffing needs into gold.staffing_need")
    parser.add_argument("--start-date", default=None, help="Planning start date YYYY-MM-DD (default: max tx date + 1 day)")
    parser.add_argument("--days", type=int, default=7, help="Number of days to plan (default: 7)")
    parser.add_argument("--cashier-prod", type=float, default=33.0, help="Customers served per cashier per hour")
    parser.add_argument("--floor-prod", type=float, default=210.0, help="Units handled per floor staff per hour")
    parser.add_argument("--use-baseline", action="store_true", help="Force last-week baseline even if forecast tables exist")
    args = parser.parse_args()

    spark = get_spark("staffing-need", databases=("silver", "gold"))

    if args.start_date:
        start_date = datetime.date.fromisoformat(args.start_date)
    else:
        max_tx_date = spark.table("silver.transactions").agg(F.max("date").alias("d")).collect()[0]["d"]
        start_date = max_tx_date + datetime.timedelta(days=1)

    end_date = start_date + datetime.timedelta(days=args.days - 1)
    start_str = start_date.isoformat()
    end_str = end_date.isoformat()
    base_start = (start_date - datetime.timedelta(days=7)).isoformat()
    base_end = (end_date - datetime.timedelta(days=7)).isoformat()

    stores = spark.table("silver.stores").select("store_nbr")
    date_spine = spark.sql(
        f"SELECT explode(sequence(to_date('{start_str}'), to_date('{end_str}'), interval 1 day)) AS date"
    )
    grid = stores.crossJoin(date_spine)

    # 1. Daily visits (cashier driver)
    if spark.catalog.tableExists("gold.visit_forecast") and not args.use_baseline:
        visits_source = "model_forecast"
        daily_visits_df = (
            spark.table("gold.visit_forecast")
            .filter((F.col("date") >= F.lit(start_str)) & (F.col("date") <= F.lit(end_str)))
            .select("store_nbr", "date", F.col("predicted_visits").cast("double").alias("daily_visits"))
        )
    else:
        visits_source = "baseline_last_week"
        store_avg_tx = (
            spark.table("silver.transactions")
            .groupBy("store_nbr")
            .agg(F.avg("transactions").alias("_avg_tx"))
        )
        shifted_tx = (
            spark.table("silver.transactions")
            .filter((F.col("date") >= F.lit(base_start)) & (F.col("date") <= F.lit(base_end)))
            .select(
                "store_nbr",
                F.date_add("date", 7).alias("date"),
                F.col("transactions").cast("double").alias("_tx_last_week"),
            )
        )
        daily_visits_df = (
            grid.join(shifted_tx, on=["store_nbr", "date"], how="left")
            .join(store_avg_tx, on="store_nbr", how="left")
            .select(
                "store_nbr",
                "date",
                F.coalesce(F.col("_tx_last_week"), F.col("_avg_tx"), F.lit(0.0)).alias("daily_visits"),
            )
        )

    # 2. Daily unit sales (floor_staff driver)
    if spark.catalog.tableExists("gold.sales_forecast") and not args.use_baseline:
        units_source = "model_forecast"
        daily_units_df = (
            spark.table("gold.sales_forecast")
            .filter((F.col("date") >= F.lit(start_str)) & (F.col("date") <= F.lit(end_str)))
            .groupBy("store_nbr", "date")
            .agg(F.sum(F.col("predicted_sales").cast("double")).alias("daily_units"))
        )
    else:
        units_source = "baseline_last_week"
        daily_units_df = (
            spark.table("silver.sales")
            .filter(
                (F.col("date") >= F.lit(base_start))
                & (F.col("date") <= F.lit(base_end))
                & (~F.col("is_return"))
                & (F.col("unit_sales") > 0)
            )
            .groupBy("store_nbr", F.date_add("date", 7).alias("date"))
            .agg(F.sum("unit_sales").cast("double").alias("daily_units"))
        )

    demand_source = f"visits:{visits_source}|units:{units_source}"

    # 3. Roll up 30-min weights in gold.hour_share to hourly weights
    hourly_weights = (
        spark.table("gold.hour_share")
        .groupBy("day_group", "hour")
        .agg(F.sum("weight").alias("hour_weight"))
    )

    daily_plan = (
        grid.join(daily_visits_df, on=["store_nbr", "date"], how="left")
        .join(daily_units_df, on=["store_nbr", "date"], how="left")
        .fillna({"daily_visits": 0.0, "daily_units": 0.0})
        .withColumn("day_of_week", ((F.dayofweek("date") + 5) % 7) + 1)
        .withColumn(
            "day_group",
            F.when(F.col("day_of_week") <= 4, F.lit("Mon-Thu"))
            .when(F.col("day_of_week") == 5, F.lit("Fri"))
            .when(F.col("day_of_week") == 6, F.lit("Sat"))
            .otherwise(F.lit("Sun")),
        )
    )

    staffing_df = (
        daily_plan.join(hourly_weights, on="day_group", how="inner")
        .withColumn("expected_visits", F.round(F.col("daily_visits") * F.col("hour_weight"), 2))
        .withColumn("expected_units", F.round(F.col("daily_units") * F.col("hour_weight"), 2))
        .withColumn(
            "cashiers_needed",
            F.greatest(F.lit(1), F.ceil(F.col("expected_visits") / F.lit(args.cashier_prod)).cast("int")),
        )
        .withColumn(
            "floor_staff_needed",
            F.greatest(F.lit(1), F.ceil(F.col("expected_units") / F.lit(args.floor_prod)).cast("int")),
        )
        .withColumn(
            "total_staff_needed",
            F.col("cashiers_needed") + F.col("floor_staff_needed"),
        )
        .withColumn("demand_source", F.lit(demand_source))
        .select(
            "store_nbr",
            "date",
            "day_group",
            "hour",
            "expected_visits",
            "expected_units",
            "cashiers_needed",
            "floor_staff_needed",
            "total_staff_needed",
            "demand_source",
        )
        .orderBy("store_nbr", "date", "hour")
        .cache()
    )

    total_rows = staffing_df.count()
    store_cnt = staffing_df.select("store_nbr").distinct().count()
    null_cnt = staffing_df.filter(
        F.col("expected_visits").isNull()
        | F.col("expected_units").isNull()
        | F.col("cashiers_needed").isNull()
        | F.col("floor_staff_needed").isNull()
    ).count()
    assert store_cnt == 54, f"Expected 54 stores, got {store_cnt}"
    assert null_cnt == 0, f"Found {null_cnt} null rows in staffing_need"

    (
        staffing_df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable("gold.staffing_need")
    )

    print(
        f"[DONE] gold.staffing_need written ({total_rows} rows, window={start_str}..{end_str}, "
        f"source={demand_source})"
    )
    print("=== SAMPLE ANSWER: Store 5, Saturday at 18:00 ===")
    staffing_df.filter(
        (F.col("store_nbr") == 5) & (F.col("day_group") == "Sat") & (F.col("hour") == 18)
    ).show(truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
