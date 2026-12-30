import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import Window, functions as F
from common.spark_utils import (
    CALENDAR_END,
    CALENDAR_START,
    get_spark,
    verify_reconciliation,
    write_quarantine,
)


def main() -> None:
    spark = get_spark("silver-oil")
    raw = spark.table("bronze.oil").cache()
    bronze_cnt = raw.count()

    raw_price_str = F.trim(F.col("dcoilwtico"))
    parsed = raw.select(
        F.to_date(F.trim(F.col("date")), "yyyy-MM-dd").alias("date"),
        raw_price_str.alias("raw_price_str"),
        F.when(raw_price_str.isNull() | (raw_price_str == ""), F.lit(None).cast("double"))
        .otherwise(raw_price_str.cast("double"))
        .alias("dcoilwtico"),
        F.col("ingested_at"),
        F.to_json(F.struct(*[F.col(c) for c in raw.columns])).alias("raw_record"),
    )

    reason_expr = F.when(F.col("date").isNull(), F.lit("invalid_date")).when(
        F.col("raw_price_str").isNotNull()
        & (F.col("raw_price_str") != "")
        & (F.col("dcoilwtico").isNull() | (F.col("dcoilwtico") <= 0)),
        F.lit("invalid_oil_price"),
    )
    flagged = parsed.withColumn("reason", reason_expr).cache()

    bad_df = flagged.filter(F.col("reason").isNotNull())
    valid_df = flagged.filter(F.col("reason").isNull())
    quarantine_cnt = write_quarantine(spark, "oil", bad_df)

    w_dedup = Window.partitionBy("date").orderBy(F.col("ingested_at").desc_nulls_last())
    valid_cnt = valid_df.count()
    valid_dedup = (
        valid_df.withColumn("_rn", F.row_number().over(w_dedup))
        .filter(F.col("_rn") == 1)
        .select("date", F.col("dcoilwtico").alias("raw_dcoilwtico"))
        .cache()
    )
    valid_dedup_cnt = valid_dedup.count()
    dedup_cnt = valid_cnt - valid_dedup_cnt

    verify_reconciliation("oil", bronze_cnt, valid_dedup_cnt, quarantine_cnt, dedup_cnt)

    date_spine = spark.sql(
        f"""
        SELECT explode(sequence(to_date('{CALENDAR_START}'), to_date('{CALENDAR_END}'), interval 1 day)) AS date
        """
    )

    w_ffill = Window.orderBy("date").rowsBetween(Window.unboundedPreceding, 0)
    w_bfill = Window.orderBy("date").rowsBetween(0, Window.unboundedFollowing)

    filled = (
        date_spine.join(valid_dedup, on="date", how="left")
        .withColumn("ffill", F.last("raw_dcoilwtico", ignorenulls=True).over(w_ffill))
        .withColumn("bfill", F.first("raw_dcoilwtico", ignorenulls=True).over(w_bfill))
        .select(
            "date",
            F.coalesce(F.col("ffill"), F.col("bfill")).alias("dcoilwtico"),
            F.col("raw_dcoilwtico").isNull().alias("is_imputed"),
        )
        .orderBy("date")
        .cache()
    )

    final_cnt = filled.count()
    null_cnt = filled.filter(F.col("dcoilwtico").isNull()).count()
    imputed_cnt = filled.filter(F.col("is_imputed")).count()
    assert final_cnt == 1704, f"Expected 1704 daily oil rows, got {final_cnt}"
    assert null_cnt == 0, f"Expected 0 null oil prices after fill, got {null_cnt}"

    (
        filled.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable("silver.oil")
    )
    print(f"[DONE] silver.oil written ({final_cnt} rows, imputed={imputed_cnt}, nulls={null_cnt})")
    spark.stop()


if __name__ == "__main__":
    main()
