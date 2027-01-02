import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import Window, functions as F
from common.spark_utils import get_spark, verify_reconciliation, write_quarantine


def process_month(spark, month: str, stores_df, items_df) -> None:
    raw = spark.table("bronze.sales").filter(F.col("month") == month)

    raw_promo = F.lower(F.trim(F.col("onpromotion")))
    parsed = raw.select(
        F.trim(F.col("id")).cast("bigint").alias("id"),
        F.to_date(F.trim(F.col("date")), "yyyy-MM-dd").alias("date"),
        F.trim(F.col("store_nbr")).cast("int").alias("store_nbr"),
        F.trim(F.col("item_nbr")).cast("int").alias("item_nbr"),
        F.trim(F.col("unit_sales")).cast("double").alias("unit_sales"),
        raw_promo.alias("_raw_promo"),
        F.when(raw_promo.isNull() | (raw_promo == ""), F.lit("unknown"))
        .when(raw_promo == "true", F.lit("true"))
        .when(raw_promo == "false", F.lit("false"))
        .otherwise(F.lit(None))
        .alias("onpromotion"),
        F.col("month").alias("month"),
        F.col("ingested_at"),
    )

    checked = (
        parsed.join(F.broadcast(stores_df), F.col("store_nbr") == F.col("_valid_store_nbr"), "left")
        .join(F.broadcast(items_df), F.col("item_nbr") == F.col("_valid_item_nbr"), "left")
    )

    reason_expr = (
        F.when(F.col("id").isNull(), F.lit("invalid_id"))
        .when(F.col("date").isNull(), F.lit("invalid_date"))
        .when(F.col("store_nbr").isNull(), F.lit("invalid_store_nbr"))
        .when(F.col("_valid_store_nbr").isNull(), F.lit("unknown_store_nbr"))
        .when(F.col("item_nbr").isNull(), F.lit("invalid_item_nbr"))
        .when(F.col("_valid_item_nbr").isNull(), F.lit("unknown_item_nbr"))
        .when(F.col("unit_sales").isNull(), F.lit("invalid_unit_sales"))
        .when(F.col("onpromotion").isNull(), F.lit("invalid_onpromotion"))
    )
    flagged = (
        checked.withColumn("reason", reason_expr)
        .drop("_valid_store_nbr", "_valid_item_nbr")
        .cache()
    )

    bronze_cnt = flagged.count()
    if bronze_cnt == 0:
        print(f"[SKIP] bronze.sales has 0 rows for month={month}")
        flagged.unpersist(blocking=True)
        return

    bad_df = (
        flagged.filter(F.col("reason").isNotNull())
        .withColumn(
            "raw_record",
            F.to_json(F.struct("id", "date", "store_nbr", "item_nbr", "unit_sales", "_raw_promo", "month")),
        )
    )
    quarantine_cnt = write_quarantine(spark, f"sales:{month}", bad_df)

    valid_df = flagged.filter(F.col("reason").isNull())
    valid_cnt = valid_df.count()
    w_dedup = Window.partitionBy("id").orderBy(F.col("ingested_at").desc_nulls_last())
    clean_df = (
        valid_df.withColumn("_rn", F.row_number().over(w_dedup))
        .filter(F.col("_rn") == 1)
        .select(
            "id",
            "date",
            "store_nbr",
            "item_nbr",
            "unit_sales",
            (F.col("unit_sales") < 0).alias("is_return"),
            "onpromotion",
            "month",
        )
        .cache()
    )
    silver_cnt = clean_df.count()
    flagged.unpersist(blocking=True)
    dedup_cnt = valid_cnt - silver_cnt

    verify_reconciliation(f"sales:{month}", bronze_cnt, silver_cnt, quarantine_cnt, dedup_cnt)

    if spark.catalog.tableExists("silver.sales"):
        clean_df.createOrReplaceTempView("_sales_stage")
        spark.sql(
            f"""
            MERGE INTO silver.sales AS t
            USING _sales_stage AS s
            ON t.month = '{month}' AND t.month = s.month AND t.id = s.id
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
            """
        )
        mode_used = "MERGE"
    else:
        (
            clean_df.write.format("delta")
            .mode("overwrite")
            .partitionBy("month")
            .saveAsTable("silver.sales")
        )
        mode_used = "CREATE"

    returns_cnt = clean_df.filter(F.col("is_return")).count()
    print(f"[DONE] silver.sales month={month} ({mode_used}): rows={silver_cnt}, returns={returns_cnt}")

    clean_df.unpersist(blocking=True)


def main() -> None:
    parser = argparse.ArgumentParser(description="Clean bronze.sales into silver.sales month-by-month")
    parser.add_argument("--month", help="Optional YYYY-MM partition to process", default=None)
    parser.add_argument("--start-month", help="Optional resume from YYYY-MM inclusive", default=None)
    args = parser.parse_args()

    spark = get_spark("silver-sales")
    stores_df = spark.table("silver.stores").select(F.col("store_nbr").alias("_valid_store_nbr")).cache()
    items_df = spark.table("silver.items").select(F.col("item_nbr").alias("_valid_item_nbr")).cache()

    if args.month:
        months = [args.month]
    else:
        months = [
            row["month"]
            for row in spark.table("bronze.sales").select("month").distinct().orderBy("month").collect()
        ]
        if args.start_month:
            months = [m for m in months if m >= args.start_month]

    print(f"[INFO] Processing {len(months)} month partition(s): {months}")
    for m in months:
        process_month(spark, m, stores_df, items_df)

    total_rows = spark.table("silver.sales").count()
    print(f"[DONE] silver.sales total rows across all partitions = {total_rows}")
    spark.stop()


if __name__ == "__main__":
    main()
