import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import Window, functions as F
from common.spark_utils import get_spark, verify_reconciliation, write_quarantine


def main() -> None:
    spark = get_spark("silver-stores")
    raw = spark.table("bronze.stores").cache()
    bronze_cnt = raw.count()

    parsed = raw.select(
        F.trim(F.col("store_nbr")).cast("int").alias("store_nbr"),
        F.trim(F.col("city")).alias("city"),
        F.trim(F.col("state")).alias("state"),
        F.trim(F.col("type")).alias("type"),
        F.trim(F.col("cluster")).cast("int").alias("cluster"),
        F.col("ingested_at"),
        F.to_json(F.struct(*[F.col(c) for c in raw.columns])).alias("raw_record"),
    )

    reason_expr = (
        F.when(F.col("store_nbr").isNull(), F.lit("invalid_store_nbr"))
        .when(F.col("cluster").isNull(), F.lit("invalid_cluster"))
        .when(F.col("city").isNull() | (F.col("city") == ""), F.lit("missing_city"))
        .when(F.col("state").isNull() | (F.col("state") == ""), F.lit("missing_state"))
        .when(F.col("type").isNull() | (F.col("type") == ""), F.lit("missing_type"))
    )
    flagged = parsed.withColumn("reason", reason_expr).cache()

    bad_df = flagged.filter(F.col("reason").isNotNull())
    valid_df = flagged.filter(F.col("reason").isNull())
    quarantine_cnt = write_quarantine(spark, "stores", bad_df)

    w = Window.partitionBy("store_nbr").orderBy(F.col("ingested_at").desc_nulls_last())
    valid_cnt = valid_df.count()
    deduped = (
        valid_df.withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .select("store_nbr", "city", "state", "type", "cluster")
        .orderBy("store_nbr")
        .cache()
    )
    silver_cnt = deduped.count()
    dedup_cnt = valid_cnt - silver_cnt

    verify_reconciliation("stores", bronze_cnt, silver_cnt, quarantine_cnt, dedup_cnt)

    (
        deduped.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable("silver.stores")
    )
    print(f"[DONE] silver.stores written ({silver_cnt} rows)")
    spark.stop()


if __name__ == "__main__":
    main()
