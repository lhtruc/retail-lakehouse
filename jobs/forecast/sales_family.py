import argparse
import datetime
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.ml import Pipeline
from pyspark.ml.feature import StringIndexer, VectorAssembler
from pyspark.ml.regression import GBTRegressor
from pyspark.sql import Window, functions as F
from common.spark_utils import get_spark

MODEL_NAME = "pyspark_ml_gbt"
BASELINE_NAME = "baseline_last_week"
MODEL_PATH = "hdfs://master:8020/models/sales_family_gbt"

FEATURE_COLS = [
    "family_idx",
    "store_type_idx",
    "cluster",
    "day_of_week",
    "day_of_month",
    "month",
    "is_weekend",
    "is_payday",
    "is_holiday",
    "is_event",
    "dcoilwtico",
    "log_lag_7",
    "log_lag_14",
    "log_roll7_lag7",
    "promo_lag_7",
]


def compute_metrics(df, actual_col: str, pred_col: str) -> tuple:
    agg = df.select(
        F.pow(
            F.log1p(F.greatest(F.lit(0.0), F.col(pred_col)))
            - F.log1p(F.greatest(F.lit(0.0), F.col(actual_col))),
            2,
        ).alias("sq_log_err"),
        F.pow(F.col(pred_col) - F.col(actual_col), 2).alias("sq_err"),
        F.abs(F.col(pred_col) - F.col(actual_col)).alias("abs_err"),
    ).agg(
        F.sqrt(F.avg("sq_log_err")).alias("rmsle"),
        F.sqrt(F.avg("sq_err")).alias("rmse"),
        F.avg("abs_err").alias("mae"),
    ).collect()[0]
    return float(agg["rmsle"]), float(agg["rmse"]), float(agg["mae"])


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Train lightweight Store x Family x Date GBT forecast and write gold.sales_forecast"
    )
    parser.add_argument("--horizon", type=int, default=7, help="Forecast horizon in days (default: 7)")
    parser.add_argument("--test-days", type=int, default=28, help="Held-out evaluation days (default: 28)")
    parser.add_argument(
        "--train-days",
        type=int,
        default=0,
        help="Training lookback window in days before test_start (0 = full history)",
    )
    parser.add_argument("--max-iter", type=int, default=25, help="GBTRegressor maxIter (default: 25)")
    parser.add_argument("--max-depth", type=int, default=5, help="GBTRegressor maxDepth (default: 5)")
    parser.add_argument("--seed", type=int, default=42, help="Random seed (default: 42)")
    args = parser.parse_args()

    spark = get_spark("forecast-sales-family", databases=("silver", "gold"))

    # 1. Aggregate clean Silver sales to Store x Family x Date
    items_dim = F.broadcast(spark.table("silver.items").select("item_nbr", "family"))
    hist = (
        spark.table("silver.sales")
        .filter((~F.col("is_return")) & (F.col("unit_sales") > 0))
        .join(items_dim, on="item_nbr", how="inner")
        .groupBy("store_nbr", "family", "date")
        .agg(
            F.sum("unit_sales").cast("double").alias("daily_units"),
            F.avg(F.when(F.col("onpromotion") == "true", 1.0).otherwise(0.0)).alias("promo_ratio"),
        )
        .cache()
    )

    max_date = hist.agg(F.max("date").alias("d")).collect()[0]["d"]
    assert max_date is not None, "silver.sales is empty; run jobs/silver/sales.py first."

    test_start = max_date - datetime.timedelta(days=args.test_days - 1)
    train_start = (
        test_start - datetime.timedelta(days=args.train_days)
        if args.train_days > 0
        else None
    )
    forecast_start = max_date + datetime.timedelta(days=1)
    forecast_end = max_date + datetime.timedelta(days=args.horizon)
    active_since = max_date - datetime.timedelta(days=14)

    test_start_str = test_start.isoformat()
    train_start_str = train_start.isoformat() if train_start else None
    max_date_str = max_date.isoformat()
    forecast_start_str = forecast_start.isoformat()
    forecast_end_str = forecast_end.isoformat()
    active_since_str = active_since.isoformat()

    train_window_label = f"{train_start_str}..{(test_start - datetime.timedelta(days=1)).isoformat()}" if train_start_str else f"FULL..{(test_start - datetime.timedelta(days=1)).isoformat()}"
    print(
        f"[CONFIG] max_date={max_date_str} | train={train_window_label} (train_days={args.train_days}) "
        f"| test={test_start_str}..{max_date_str} "
        f"| forecast={forecast_start_str}..{forecast_end_str} "
        f"| maxIter={args.max_iter} | maxDepth={args.max_depth} | seed={args.seed}"
    )

    # 2. Build unified historical + future grid for active (store_nbr, family) pairs
    active_sf = (
        hist.filter(F.col("date") >= F.lit(active_since_str))
        .select("store_nbr", "family")
        .distinct()
        .cache()
    )
    expected_stores = active_sf.select("store_nbr").distinct().count()
    forecast_dates = spark.sql(
        f"SELECT explode(sequence(to_date('{forecast_start_str}'), to_date('{forecast_end_str}'), interval 1 day)) AS date"
    )
    future_grid = (
        active_sf.crossJoin(forecast_dates)
        .withColumn("daily_units", F.lit(None).cast("double"))
    )

    base_grid = hist.select("store_nbr", "family", "date", "daily_units").unionByName(
        future_grid.select("store_nbr", "family", "date", "daily_units")
    )

    # 3. Direct 7-day-ahead calendar-date lags (handles month gaps safely, zero leakage)
    lag7_df = hist.select(
        "store_nbr",
        "family",
        F.date_add("date", 7).alias("date"),
        F.col("daily_units").alias("lag_7"),
        F.col("promo_ratio").alias("promo_lag_7"),
    )
    lag14_df = hist.select(
        "store_nbr",
        "family",
        F.date_add("date", 14).alias("date"),
        F.col("daily_units").alias("lag_14"),
    )

    w_roll7 = (
        Window.partitionBy("store_nbr", "family")
        .orderBy(F.datediff(F.col("date"), F.lit("1970-01-01")))
        .rangeBetween(-6, 0)
    )
    roll7_lag7_df = (
        hist.withColumn("_roll7", F.avg("daily_units").over(w_roll7))
        .select(
            "store_nbr",
            "family",
            F.date_add("date", 7).alias("date"),
            F.col("_roll7").alias("rolling_mean_7_lag7"),
        )
    )

    # Mean strictly computed on train period to avoid test leakage
    mean_src = hist.filter(F.col("date") < F.lit(test_start_str))
    if train_start_str:
        mean_src = mean_src.filter(F.col("date") >= F.lit(train_start_str))
    sf_train_mean = (
        mean_src.groupBy("store_nbr", "family")
        .agg(F.avg("daily_units").alias("sf_train_mean"))
    )

    cal_df = spark.table("silver.store_calendar").select(
        "store_nbr",
        "date",
        F.col("day_of_week").cast("double").alias("day_of_week"),
        F.col("day_of_month").cast("double").alias("day_of_month"),
        F.col("month").cast("double").alias("month"),
        F.col("is_weekend").cast("double").alias("is_weekend"),
        F.col("is_payday").cast("double").alias("is_payday"),
        F.col("is_holiday").cast("double").alias("is_holiday"),
        F.col("is_event").cast("double").alias("is_event"),
    )
    stores_df = F.broadcast(
        spark.table("silver.stores").select(
            "store_nbr",
            F.col("type").alias("store_type"),
            F.col("cluster").cast("double").alias("cluster"),
        )
    )
    oil_df = F.broadcast(
        spark.table("silver.oil").select(
            "date",
            F.col("dcoilwtico").cast("double").alias("dcoilwtico"),
        )
    )

    features_raw = (
        base_grid
        .join(lag7_df, on=["store_nbr", "family", "date"], how="left")
        .join(lag14_df, on=["store_nbr", "family", "date"], how="left")
        .join(roll7_lag7_df, on=["store_nbr", "family", "date"], how="left")
        .join(sf_train_mean, on=["store_nbr", "family"], how="left")
        .join(cal_df, on=["store_nbr", "date"], how="left")
        .join(stores_df, on="store_nbr", how="left")
        .join(oil_df, on="date", how="left")
        .withColumn("raw_lag_7", F.col("lag_7"))
        .withColumn(
            "lag_7_filled",
            F.coalesce(F.col("lag_7"), F.col("sf_train_mean"), F.lit(0.0)),
        )
        .withColumn(
            "lag_14_filled",
            F.coalesce(F.col("lag_14"), F.col("lag_7_filled"), F.lit(0.0)),
        )
        .withColumn(
            "roll7_filled",
            F.coalesce(F.col("rolling_mean_7_lag7"), F.col("lag_7_filled"), F.lit(0.0)),
        )
        .withColumn("promo_lag_7", F.coalesce(F.col("promo_lag_7"), F.lit(0.0)))
        .withColumn("dcoilwtico", F.coalesce(F.col("dcoilwtico"), F.lit(0.0)))
        .withColumn("log_lag_7", F.log1p(F.greatest(F.lit(0.0), F.col("lag_7_filled"))))
        .withColumn("log_lag_14", F.log1p(F.greatest(F.lit(0.0), F.col("lag_14_filled"))))
        .withColumn("log_roll7_lag7", F.log1p(F.greatest(F.lit(0.0), F.col("roll7_filled"))))
        .withColumn("label", F.log1p(F.greatest(F.lit(0.0), F.col("daily_units"))))
    )

    # 4. Time-based train / test split (never inside Silver!)
    train_filter = (
        (F.col("date") < F.lit(test_start_str))
        & F.col("raw_lag_7").isNotNull()
        & F.col("daily_units").isNotNull()
    )
    if train_start_str:
        train_filter = train_filter & (F.col("date") >= F.lit(train_start_str))
    train_df = features_raw.filter(train_filter).repartition(24).cache()
    test_df = (
        features_raw.filter(
            (F.col("date") >= F.lit(test_start_str))
            & (F.col("date") <= F.lit(max_date_str))
            & F.col("raw_lag_7").isNotNull()
            & F.col("daily_units").isNotNull()
        )
        .cache()
    )
    forecast_in = (
        features_raw.filter(
            (F.col("date") >= F.lit(forecast_start_str))
            & (F.col("date") <= F.lit(forecast_end_str))
        )
        .cache()
    )

    train_rows = train_df.count()
    test_rows = test_df.count()
    forecast_input_rows = forecast_in.count()
    hist.unpersist()
    print(f"[SPLIT] train_rows={train_rows} | test_rows={test_rows} | forecast_rows={forecast_input_rows}")
    assert train_rows > 0 and test_rows > 0, "Insufficient train/test rows for modeling."

    # 5. Fit PySpark MLlib GBT pipeline
    pipeline = Pipeline(
        stages=[
            StringIndexer(inputCol="family", outputCol="family_idx", handleInvalid="keep"),
            StringIndexer(inputCol="store_type", outputCol="store_type_idx", handleInvalid="keep"),
            VectorAssembler(inputCols=FEATURE_COLS, outputCol="features", handleInvalid="keep"),
            GBTRegressor(
                featuresCol="features",
                labelCol="label",
                maxIter=args.max_iter,
                maxDepth=args.max_depth,
                maxBins=64,
                seed=args.seed,
            ),
        ]
    )

    model = pipeline.fit(train_df)

    # 6. Evaluate BOTH Baseline (last week) and GBT on identical held-out test rows
    scored_test = (
        model.transform(test_df)
        .withColumn("pred_units", F.greatest(F.lit(0.0), F.expm1(F.col("prediction"))))
        .cache()
    )
    base_rmsle, base_rmse, base_mae = compute_metrics(scored_test, "daily_units", "raw_lag_7")
    gbt_rmsle, gbt_rmse, gbt_mae = compute_metrics(scored_test, "daily_units", "pred_units")

    print("=== HELD-OUT EVALUATION COMPARISON (lower is better) ===")
    print(f"{BASELINE_NAME:22s} | RMSLE={base_rmsle:.4f} | RMSE={base_rmse:.2f} | MAE={base_mae:.2f}")
    print(f"{MODEL_NAME:22s} | RMSLE={gbt_rmsle:.4f} | RMSE={gbt_rmse:.2f} | MAE={gbt_mae:.2f}")

    # 7. Persist trained PipelineModel to HDFS
    model.write().overwrite().save(MODEL_PATH)
    print(f"[MODEL] Saved PipelineModel to {MODEL_PATH}")

    # 8. Batch inference -> gold.sales_forecast
    forecast_out = (
        model.transform(forecast_in)
        .select(
            F.col("store_nbr").cast("int").alias("store_nbr"),
            F.col("family").cast("string").alias("family"),
            F.col("date").cast("date").alias("date"),
            F.round(F.greatest(F.lit(0.0), F.expm1(F.col("prediction"))), 2).alias("predicted_sales"),
            F.round(F.greatest(F.lit(0.0), F.col("lag_7_filled")), 2).alias("baseline_sales"),
            F.lit(MODEL_NAME).alias("model_name"),
            F.current_timestamp().alias("forecast_generated_at"),
        )
        .orderBy("store_nbr", "family", "date")
        .cache()
    )

    fc_cnt = forecast_out.count()
    fc_stores = forecast_out.select("store_nbr").distinct().count()
    fc_dates = forecast_out.select("date").distinct().count()
    fc_nulls = forecast_out.filter(
        F.col("predicted_sales").isNull() | F.col("baseline_sales").isNull()
    ).count()
    fc_neg = forecast_out.filter(F.col("predicted_sales") < 0).count()

    assert fc_nulls == 0, f"Found {fc_nulls} null predictions in gold.sales_forecast"
    assert fc_neg == 0, f"Found {fc_neg} negative predictions in gold.sales_forecast"
    assert fc_stores == expected_stores, f"Expected {expected_stores} active stores in gold.sales_forecast, got {fc_stores}"
    assert fc_dates == args.horizon, f"Expected {args.horizon} forecast dates, got {fc_dates}"

    (
        forecast_out.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable("gold.sales_forecast")
    )

    # 9. Write evaluation metrics -> gold.sales_forecast_metrics
    metrics_rows = [
        (BASELINE_NAME, test_start, max_date, int(train_rows), int(test_rows), round(base_rmsle, 6), round(base_rmse, 4), round(base_mae, 4)),
        (MODEL_NAME, test_start, max_date, int(train_rows), int(test_rows), round(gbt_rmsle, 6), round(gbt_rmse, 4), round(gbt_mae, 4)),
    ]
    metrics_df = spark.createDataFrame(
        metrics_rows,
        schema="model_name string, eval_start date, eval_end date, train_rows bigint, test_rows bigint, rmsle double, rmse double, mae double",
    ).withColumn("evaluated_at", F.current_timestamp())

    (
        metrics_df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable("gold.sales_forecast_metrics")
    )

    print(
        f"[DONE] gold.sales_forecast written ({fc_cnt} rows, {fc_stores} stores, {fc_dates} dates, "
        f"nulls={fc_nulls}, neg={fc_neg})"
    )
    print("=== SAMPLE FORECAST: Store 5, Top 10 Families on first Saturday ===")
    sat_dates = [
        r["date"]
        for r in forecast_out.select("date").distinct().orderBy("date").collect()
        if r["date"].weekday() == 5
    ]
    if sat_dates:
        forecast_out.filter(
            (F.col("store_nbr") == 5) & (F.col("date") == F.lit(sat_dates[0]))
        ).orderBy(F.col("predicted_sales").desc()).show(10, truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()
