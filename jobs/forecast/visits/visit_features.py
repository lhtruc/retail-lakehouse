"""Tạo gold.visit_features: đầu vào cho model dự báo số khách.

Mỗi dòng là một cửa hàng, một ngày. Ngày cần dự báo có đủ đầu vào nhưng `visits` để trống.

spark-submit /opt/jobs/forecast/visits/visit_features.py --today 2017-07-31
"""
import argparse
import sys
from datetime import date, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from pyspark.sql import Window, functions as F
from common.spark_utils import get_spark

TABLE = "gold.visit_features"
HORIZON = 7  # dự báo trước 7 ngày, nên chỉ dùng số khách từ 7 ngày trước trở về
LAG_WEEKS = [1, 2, 3, 4]

COLUMNS = [
    "store_nbr", "date", "visits",
    "lag_7", "lag_14", "lag_21", "lag_28",
    "dow_mean", "dow_median", "dow_std", "dow_min", "dow_max", "mean_28",
    "day_of_week", "is_weekend", "day_of_month", "month",
    "is_payday", "days_since_payday",
    "is_holiday", "prev_is_holiday", "next_is_holiday", "holiday_length",
    "type", "cluster",
]


def by_store():
    """Các ngày liên tiếp của một cửa hàng."""
    return Window.partitionBy("store_nbr").orderBy("date")


def by_weekday():
    """Các ngày cùng thứ của một cửa hàng: dòng trước là tuần trước."""
    return Window.partitionBy("store_nbr", "day_of_week").orderBy("date")


def add_payday_features(df):
    """Lương trả ngày 15 và ngày cuối tháng."""
    day = F.col("day_of_month")
    return df.withColumn(
        "days_since_payday",
        F.when(F.col("is_payday"), 0).when(day < 15, day).otherwise(day - 15),
    )


def add_holiday_features(df):
    """Lễ hôm trước, hôm sau, và số ngày nghỉ liền nhau của đợt lễ."""
    is_day_off = F.col("is_holiday") | (F.col("is_weekend") & ~F.col("is_work_day"))
    # Số ngày làm việc đã qua: không đổi trong suốt một đợt nghỉ, nên dùng làm mã của đợt
    block = Window.partitionBy("store_nbr", "block_id")
    return (
        df.withColumn("prev_is_holiday", F.lag("is_holiday", 1, False).over(by_store()))
        .withColumn("next_is_holiday", F.lead("is_holiday", 1, False).over(by_store()))
        .withColumn("is_day_off", is_day_off)
        .withColumn("block_id", F.sum((~F.col("is_day_off")).cast("int")).over(by_store()))
        .withColumn("days_off", F.sum(F.col("is_day_off").cast("int")).over(block))
        .withColumn("has_holiday", F.max("is_holiday").over(block))
        .withColumn(
            "holiday_length",
            F.when(F.col("is_day_off") & F.col("has_holiday"), F.col("days_off")).otherwise(0),
        )
    )


def add_visit_features(df):
    """Số khách cùng thứ của 4 tuần trước và mức khách chung. Cần đủ mọi ngày, không hở ngày nào."""
    last_4_weeks = by_weekday().rowsBetween(-4, -1)
    last_28_days = by_store().rowsBetween(-HORIZON - 27, -HORIZON)
    df = (
        df.withColumn("dow_mean", F.avg("visits").over(last_4_weeks))
        .withColumn("dow_median", F.percentile("visits", F.lit(0.5)).over(last_4_weeks))
        .withColumn("dow_std", F.stddev_pop("visits").over(last_4_weeks))
        .withColumn("dow_min", F.min("visits").over(last_4_weeks))
        .withColumn("dow_max", F.max("visits").over(last_4_weeks))
        .withColumn("mean_28", F.avg("visits").over(last_28_days))
    )
    for week in LAG_WEEKS:
        lag = F.lag("visits", week).over(by_weekday())
        # Tuần nào thiếu số thì thay bằng trung bình các tuần còn lại
        df = df.withColumn(f"lag_{week * 7}", F.coalesce(lag, F.col("dow_mean")))
    return df


def build_features(transactions, calendar, stores, today):
    last_day = today + timedelta(days=HORIZON)
    visits = transactions.filter(F.col("date") <= today).select(
        "store_nbr", "date", F.col("transactions").alias("visits")
    )
    # Đặc trưng ngày lễ tính trước khi cắt ngày, để ngày cuối vẫn biết hôm sau có lễ không
    days = add_holiday_features(add_payday_features(calendar)).filter(F.col("date") <= last_day)
    features = add_visit_features(days.join(visits, ["store_nbr", "date"], "left"))

    is_future = F.col("date") > today
    can_learn = F.col("visits").isNotNull() & F.col("dow_mean").isNotNull()
    return (
        features.filter(is_future | can_learn)
        .join(F.broadcast(stores), "store_nbr")
        .select(*COLUMNS)
    )


def check_features(df, today, store_count):
    """Dừng job nếu trùng dòng, thiếu ngày cần dự báo, hoặc đầu vào còn trống."""
    inputs = [c for c in COLUMNS if c != "visits"]
    has_null = F.greatest(*[F.col(c).isNull() for c in inputs])
    is_future = F.col("date") > today
    result = df.agg(
        F.count("*").alias("total"),
        F.countDistinct("store_nbr", "date").alias("unique"),
        F.count_if(is_future).alias("future"),
        F.count_if(has_null).alias("nulls"),
    ).first()

    assert result["total"] == result["unique"], "Trùng cửa hàng, ngày"
    assert result["future"] == store_count * HORIZON, f"Thiếu ngày cần dự báo: {result['future']}"
    assert result["nulls"] == 0, f"{result['nulls']} dòng có đầu vào trống"
    print(f"[DONE] {TABLE}: {result['total'] - result['future']} dòng để học, "
          f"{result['future']} dòng cần dự báo")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--today", type=date.fromisoformat, default=date(2017, 7, 31),
                        help="Ngày cuối đã có số khách, dự báo 7 ngày sau đó")
    today = parser.parse_args().today

    spark = get_spark("gold-visit-features", databases=("gold",))
    spark.conf.set("spark.sql.shuffle.partitions", 6)  # dữ liệu nhỏ, mặc định 200 là quá nhiều
    stores = spark.table("silver.stores").select("store_nbr", "type", "cluster")
    features = build_features(
        spark.table("silver.transactions"), spark.table("silver.store_calendar"), stores, today
    ).cache()

    check_features(features, today, stores.count())
    (
        features.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(TABLE)
    )
    spark.stop()


if __name__ == "__main__":
    main()
