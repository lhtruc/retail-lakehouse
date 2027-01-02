"""Dự báo số khách 7 ngày tới: gold.visit_features -> gold.visit_forecast, gold.forecast_metrics.

1. Học trên dữ liệu cũ, chấm điểm trên 4 tuần cuối, so với cách đoán đơn giản.
2. Học lại trên toàn bộ dữ liệu rồi dự báo.

spark-submit /opt/jobs/forecast/visits/visit_forecast.py --today 2017-07-31
"""
import argparse
import sys
from datetime import date, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from pyspark.ml import Pipeline
from pyspark.ml.feature import StringIndexer, VectorAssembler
from pyspark.ml.regression import GBTRegressor
from pyspark.sql import functions as F
from common.spark_utils import get_spark

HORIZON = 7
TEST_DAYS = 28

CATEGORIES = ["store_nbr", "type"]
NUMBERS = [
    "lag_7", "lag_14", "lag_21", "lag_28",
    "dow_mean", "dow_median", "dow_std", "dow_min", "dow_max", "mean_28",
    "day_of_week", "is_weekend", "day_of_month", "month",
    "is_payday", "days_since_payday",
    "is_holiday", "prev_is_holiday", "next_is_holiday", "holiday_length",
    "cluster",
]

# Tên cách đoán -> cột chứa số khách đoán được
METHODS = {
    "last_week": "lag_7",
    "mean_4_weeks": "dow_mean",
    "gbt": "predicted_visits",
}


def train(rows):
    """Model học tỷ lệ so với mức thường ngày (dow_mean), nhờ vậy cửa hàng lớn nhỏ học chung được."""
    rows = rows.withColumn("label", F.log(F.col("visits") / F.col("dow_mean")))
    indexed = [f"{c}_index" for c in CATEGORIES]
    return Pipeline(stages=[
        StringIndexer(inputCols=CATEGORIES, outputCols=indexed),
        VectorAssembler(inputCols=NUMBERS + indexed, outputCol="features"),
        # maxBins phải lớn hơn số cửa hàng (54)
        GBTRegressor(maxIter=20, maxDepth=5, maxBins=64, seed=42),
    ]).fit(rows)


def predict(model, rows):
    """Đổi tỷ lệ model đoán về lại số khách."""
    visits = F.exp("prediction") * F.col("dow_mean")
    return model.transform(rows).withColumn("predicted_visits", F.round(visits).cast("int"))


def evaluate(predictions, method, column):
    """mae: lệch trung bình bao nhiêu khách. wape: tổng lệch chiếm bao nhiêu % tổng khách."""
    error = F.col(column) - F.col("visits")
    return predictions.agg(
        F.min("date").alias("test_start"),
        F.max("date").alias("test_end"),
        F.lit(method).alias("method"),
        F.round(F.avg(F.abs(error)), 2).alias("mae"),
        F.round(F.sqrt(F.avg(error * error)), 2).alias("rmse"),
        F.round(F.sum(F.abs(error)) / F.sum("visits") * 100, 2).alias("wape"),
    )


def write(df, table, condition):
    """Chỉ thay các dòng thỏa điều kiện, giữ lại kết quả của những lần dự báo trước."""
    (
        df.coalesce(1).write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", condition)
        .saveAsTable(table)
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--today", type=date.fromisoformat, default=date(2017, 7, 31),
                        help="Ngày cuối đã có số khách, giống lúc chạy visit_features.py")
    today = parser.parse_args().today
    test_start = today - timedelta(days=TEST_DAYS - 1)
    last_day = today + timedelta(days=HORIZON)

    spark = get_spark("gold-visit-forecast", databases=("gold",))
    spark.conf.set("spark.sql.shuffle.partitions", 6)
    features = spark.table("gold.visit_features").cache()
    past = features.filter(F.col("visits").isNotNull())
    future = features.filter(F.col("visits").isNull())

    feature_day = past.agg(F.max("date")).first()[0]
    assert feature_day == today, f"visit_features đang tính tới {feature_day}, hãy chạy lại với --today {today}"

    # 1. Chấm điểm trên 4 tuần cuối
    model = train(past.filter(F.col("date") < test_start))
    predictions = predict(model, past.filter(F.col("date") >= test_start)).cache()
    last_week, mean_4_weeks, gbt = [evaluate(predictions, m, c) for m, c in METHODS.items()]
    metrics = last_week.unionByName(mean_4_weeks).unionByName(gbt).cache()
    metrics.show()

    # 2. Học lại trên toàn bộ rồi dự báo
    forecast = predict(train(past), future).select("store_nbr", "date", "predicted_visits").cache()
    forecast_count = forecast.count()
    assert forecast_count == future.count() > 0, "Số dòng dự báo không đúng"

    write(metrics, "gold.forecast_metrics", f"test_end = '{today}'")
    write(forecast, "gold.visit_forecast", f"date > '{today}' AND date <= '{last_day}'")
    print(f"[DONE] gold.visit_forecast: {forecast_count} dòng, từ {today + timedelta(days=1)} đến {last_day}")
    spark.stop()


if __name__ == "__main__":
    main()
