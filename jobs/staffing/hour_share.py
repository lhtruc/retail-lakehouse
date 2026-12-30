import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import functions as F
from common.spark_utils import get_spark

LANDING_PATH = "/landing/favorita/hourly_weights.csv"
VALID_DAY_GROUPS = ("Mon-Thu", "Fri", "Sat", "Sun")


def main() -> None:
    spark = get_spark("staffing-hour-share", databases=("silver", "gold"))

    raw = spark.read.option("header", True).csv(LANDING_PATH)
    df = raw.select(
        F.trim(F.col("day_group")).alias("day_group"),
        F.trim(F.col("slot_start")).alias("slot_start"),
        F.trim(F.col("hour")).cast("int").alias("hour"),
        F.trim(F.col("source_receipts")).cast("int").alias("source_receipts"),
        F.trim(F.col("weight")).cast("double").alias("weight"),
    ).cache()

    total_cnt = df.count()
    bad_cnt = df.filter(
        (~F.col("day_group").isin(*VALID_DAY_GROUPS))
        | F.col("slot_start").isNull()
        | F.col("hour").isNull()
        | F.col("weight").isNull()
        | (F.col("weight") <= 0)
    ).count()
    assert bad_cnt == 0, f"Invalid rows found in hourly_weights.csv: {bad_cnt}"

    sums = df.groupBy("day_group").agg(F.sum("weight").alias("sum_w")).collect()
    assert len(sums) == len(VALID_DAY_GROUPS), f"Expected 4 day groups, got {len(sums)}"
    for row in sums:
        sw = float(row["sum_w"])
        assert abs(sw - 1.0) < 1e-4, f"Weights for {row['day_group']} sum to {sw}, expected ~1.0"

    (
        df.orderBy("day_group", "slot_start")
        .write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable("gold.hour_share")
    )
    print(f"[DONE] gold.hour_share written ({total_cnt} slots across {len(sums)} day groups)")
    spark.stop()


if __name__ == "__main__":
    main()
