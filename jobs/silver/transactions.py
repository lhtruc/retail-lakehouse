import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import Window, functions as F
from common.spark_utils import get_spark, verify_reconciliation, write_quarantine


def main() -> None:
    parser = argparse.ArgumentParser(description="Clean bronze.transactions into silver.transactions")
    parser.add_argument("--month", help="Optional YYYY-MM filter for incremental runs", default=None)
    args = parser.parse_args()

    spark = get_spark("silver-transactions")
    raw = spark.table("bronze.transactions")
    if args.month:
        raw = raw.filter(F.substring(F.trim(F.col("date")), 1, 7) == args.month)
    raw = raw.cache()
    bronze_cnt = raw.count()

    stores = spark.table("silver.stores").select(
        F.col("store_nbr").alias("_valid_store_nbr")
    )

    parsed = raw.select(
        F.to_date(F.trim(F.col("date")), "yyyy-MM-dd").alias("date"),
        F.trim(F.col("store_nbr")).cast("int").alias("store_nbr"),
        F.trim(F.col("transactions")).cast("int").alias("transactions"),
        F.col("ingested_at"),
        F.to_json(F.struct(*[F.col(c) for c in raw.columns])).alias("raw_record"),
    )

    checked = parsed.join(
        stores, F.col("store_nbr") == F.col("_valid_store_nbr"), how="left"
    )
    reason_expr = (
        F.when(F.col("date").isNull(), F.lit("invalid_date"))
        .when(F.col("store_nbr").isNull(), F.lit("invalid_store_nbr"))
        .when(F.col("_valid_store_nbr").isNull(), F.lit("unknown_store_nbr"))
        .when(
            F.col("transactions").isNull() | (F.col("transactions") <= 0),
            F.lit("invalid_transactions"),
        )
    )
    flagged = checked.withColumn("reason", reason_expr).drop("_valid_store_nbr").cache()

    bad_df = flagged.filter(F.col("reason").isNotNull())
    valid_df = flagged.filter(F.col("reason").isNull())
    quarantine_cnt = write_quarantine(spark, "transactions", bad_df)

    w_dedup = Window.partitionBy("store_nbr", "date").orderBy(
        F.col("ingested_at").desc_nulls_last()
    )
    valid_cnt = valid_df.count()
    deduped = (
        valid_df.withColumn("_rn", F.row_number().over(w_dedup))
        .filter(F.col("_rn") == 1)
        .select("date", "store_nbr", "transactions")
        .cache()
    )
    silver_cnt = deduped.count()
    dedup_cnt = valid_cnt - silver_cnt

    verify_reconciliation("transactions", bronze_cnt, silver_cnt, quarantine_cnt, dedup_cnt)

    # Flag per-store outliers using IQR (missing days are never filled with 0)
    stats = (
        deduped.groupBy("store_nbr")
        .agg(F.expr("percentile_approx(transactions, array(0.25, 0.5, 0.75))").alias("_q"))
        .select(
            "store_nbr",
            F.col("_q")[0].alias("_q1"),
            F.col("_q")[2].alias("_q3"),
        )
        .withColumn("_iqr", F.col("_q3") - F.col("_q1"))
    )

    final_df = (
        deduped.join(stats, on="store_nbr", how="left")
        .select(
            "date",
            "store_nbr",
            "transactions",
            (
                (F.col("transactions") < F.col("_q1") - 1.5 * F.col("_iqr"))
                | (F.col("transactions") > F.col("_q3") + 1.5 * F.col("_iqr"))
            ).alias("is_anomaly"),
        )
        .orderBy("date", "store_nbr")
        .cache()
    )

    anomaly_cnt = final_df.filter(F.col("is_anomaly")).count()

    if spark.catalog.tableExists("silver.transactions"):
        final_df.createOrReplaceTempView("_tx_stage")
        spark.sql(
            """
            MERGE INTO silver.transactions AS t
            USING _tx_stage AS s
            ON t.store_nbr = s.store_nbr AND t.date = s.date
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
            """
        )
        mode_used = "MERGE"
    else:
        (
            final_df.write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable("silver.transactions")
        )
        mode_used = "CREATE"

    total_after = spark.table("silver.transactions").count()
    print(
        f"[DONE] silver.transactions ({mode_used}): batch_rows={silver_cnt}, "
        f"total_rows={total_after}, anomalies={anomaly_cnt}"
    )
    spark.stop()


if __name__ == "__main__":
    main()
