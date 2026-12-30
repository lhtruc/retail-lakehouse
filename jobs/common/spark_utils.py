from pyspark.sql import SparkSession, functions as F

CUTOFF_DATE = "2016-08-01"
CALENDAR_START = "2013-01-01"
CALENDAR_END = "2017-08-31"
QUARANTINE_TABLE = "silver.quarantine"


def get_spark(app_name: str, databases=("silver",)) -> SparkSession:
    spark = SparkSession.builder.appName(app_name).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    for db in databases:
        spark.sql(f"CREATE DATABASE IF NOT EXISTS {db}")
    return spark


def ensure_quarantine_table(spark: SparkSession) -> None:
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {QUARANTINE_TABLE} (
            table_name STRING,
            reason STRING,
            raw_record STRING,
            ingested_at TIMESTAMP,
            quarantined_at TIMESTAMP
        ) USING DELTA
        """
    )


def write_quarantine(spark: SparkSession, table_name: str, bad_df) -> int:
    ensure_quarantine_table(spark)
    spark.sql(f"DELETE FROM {QUARANTINE_TABLE} WHERE table_name = '{table_name}'")
    n = bad_df.count()
    if n > 0:
        out = bad_df.select(
            F.lit(table_name).alias("table_name"),
            F.col("reason").cast("string").alias("reason"),
            F.col("raw_record").cast("string").alias("raw_record"),
            F.col("ingested_at").cast("timestamp").alias("ingested_at"),
            F.current_timestamp().alias("quarantined_at"),
        )
        out.write.format("delta").mode("append").saveAsTable(QUARANTINE_TABLE)
    return n


def verify_reconciliation(
    table_name: str,
    bronze_cnt: int,
    silver_cnt: int,
    quarantine_cnt: int,
    dedup_cnt: int,
) -> None:
    print(
        f"[RECONCILE] {table_name}: bronze={bronze_cnt} | silver={silver_cnt} "
        f"| quarantine={quarantine_cnt} | dedup={dedup_cnt}"
    )
    if bronze_cnt != silver_cnt + quarantine_cnt + dedup_cnt:
        raise AssertionError(
            f"Reconciliation failed for {table_name}: "
            f"{bronze_cnt} != {silver_cnt} + {quarantine_cnt} + {dedup_cnt}"
        )
