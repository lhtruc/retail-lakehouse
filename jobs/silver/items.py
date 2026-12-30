import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import Window, functions as F
from common.spark_utils import get_spark, verify_reconciliation, write_quarantine


def main() -> None:
    spark = get_spark("silver-items")
    raw = spark.table("bronze.items").cache()
    bronze_cnt = raw.count()

    parsed = raw.select(
        F.trim(F.col("item_nbr")).cast("int").alias("item_nbr"),
        F.trim(F.col("family")).alias("family"),
        F.trim(F.col("class")).cast("int").alias("class"),
        F.trim(F.col("perishable")).cast("int").alias("perishable_int"),
        F.col("ingested_at"),
        F.to_json(F.struct(*[F.col(c) for c in raw.columns])).alias("raw_record"),
    )

    reason_expr = (
        F.when(F.col("item_nbr").isNull(), F.lit("invalid_item_nbr"))
        .when(F.col("class").isNull(), F.lit("invalid_class"))
        .when(F.col("family").isNull() | (F.col("family") == ""), F.lit("missing_family"))
        .when(
            F.col("perishable_int").isNull() | (~F.col("perishable_int").isin(0, 1)),
            F.lit("invalid_perishable"),
        )
    )
    flagged = parsed.withColumn("reason", reason_expr).cache()

    bad_df = flagged.filter(F.col("reason").isNotNull())
    valid_df = flagged.filter(F.col("reason").isNull())
    quarantine_cnt = write_quarantine(spark, "items", bad_df)

    w = Window.partitionBy("item_nbr").orderBy(F.col("ingested_at").desc_nulls_last())
    valid_cnt = valid_df.count()
    deduped = (
        valid_df.withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .select(
            "item_nbr",
            "family",
            "class",
            (F.col("perishable_int") == 1).alias("perishable"),
        )
        .orderBy("item_nbr")
        .cache()
    )
    silver_cnt = deduped.count()
    dedup_cnt = valid_cnt - silver_cnt

    verify_reconciliation("items", bronze_cnt, silver_cnt, quarantine_cnt, dedup_cnt)

    (
        deduped.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable("silver.items")
    )
    print(f"[DONE] silver.items written ({silver_cnt} rows)")
    spark.stop()


if __name__ == "__main__":
    main()
