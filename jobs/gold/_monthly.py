"""Shared monthly Gold job helpers; use the team's existing Spark configuration."""
import argparse
import re
from datetime import datetime

from pyspark.sql import functions as F


def month_arg(description):
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("--month", required=True, help="YYYY-MM to rebuild from Silver")
    args = parser.parse_args()
    if not re.fullmatch(r"\d{4}-\d{2}", args.month):
        parser.error("--month must be YYYY-MM")
    try:
        datetime.strptime(args.month, "%Y-%m")
    except ValueError:
        parser.error("--month is not a valid calendar month")
    return args.month


def sales_for_month(spark, month):
    """Read only the requested Silver partition and reject inconsistent dates."""
    frame = spark.table("silver.sales").filter(F.col("month") == month)
    if frame.filter(
        F.col("date").isNull() | (F.date_format("date", "yyyy-MM") != month)
    ).limit(1).count():
        raise ValueError(f"silver.sales contains inconsistent dates in month={month}")
    return frame


def store_dimension(spark):
    return spark.table("silver.stores").select(
        "store_nbr", "city", "state", F.col("type").alias("store_type"), "cluster"
    )


def assert_unique(df, keys, name):
    if df.groupBy(*keys).count().filter(F.col("count") > 1).limit(1).count():
        raise ValueError(f"{name} has duplicate keys: {keys}")


def assert_not_null(df, columns, name):
    condition = F.lit(False)
    for column in columns:
        condition = condition | F.col(column).isNull()
    if df.filter(condition).limit(1).count():
        raise ValueError(f"{name} has missing required values: {columns}")


def write_month(spark, df, table, month, keys):
    """Atomically replace one month; never overwrite other months on rerun."""
    df = df.persist()
    try:
        row_count = df.count()
        if row_count == 0:
            raise ValueError(f"No data for {table}, month={month}; nothing written.")
        assert_not_null(df, [*keys, "month"], table)
        assert_unique(df, keys, table)
        if df.filter(F.col("month") != month).limit(1).count():
            raise ValueError(f"{table} received rows outside month={month}")

        writer = df.write.format("delta").partitionBy("month")
        if spark.catalog.tableExists(table):
            writer.mode("overwrite").option("replaceWhere", f"month = '{month}'").saveAsTable(table)
        else:
            writer.mode("errorifexists").saveAsTable(table)
        print(f"[DONE] {table} month={month}: {row_count} rows")
    finally:
        df.unpersist()
