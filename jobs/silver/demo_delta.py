import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import functions as F
from common.spark_utils import get_spark


def hdfs_dir_bytes(spark, path_str: str) -> int:
    fs = spark._jvm.org.apache.hadoop.fs.FileSystem.get(spark._jsc.hadoopConfiguration())
    p = spark._jvm.org.apache.hadoop.fs.Path(path_str)
    return int(fs.getContentSummary(p).getLength())


def bench(fn, runs: int = 3) -> tuple:
    times = []
    for _ in range(runs):
        t0 = time.perf_counter()
        fn()
        times.append(time.perf_counter() - t0)
    return min(times), sum(times) / len(times), times


def main() -> None:
    spark = get_spark("demo-delta-benchmarks", databases=("silver",))

    print("\n============================================================")
    print("PART 1: CSV vs DELTA PARQUET (Storage & Query Speed)")
    print("============================================================")
    csv_path = "/landing/favorita/sales.csv"
    delta_raw_bytes = hdfs_dir_bytes(spark, "/warehouse/silver.db/sales")
    csv_bytes = hdfs_dir_bytes(spark, csv_path)
    detail = spark.sql("DESCRIBE DETAIL silver.sales").collect()[0]
    active_delta_bytes = int(detail["sizeInBytes"])
    active_delta_files = int(detail["numFiles"])

    print(f"[SIZE] Raw CSV ({csv_path}):             {csv_bytes / (1024**2):.2f} MB")
    print(f"[SIZE] Active Delta (silver.sales):      {active_delta_bytes / (1024**2):.2f} MB ({active_delta_files} files)")
    print(f"[SIZE] Total HDFS Dir (incl. history):   {delta_raw_bytes / (1024**2):.2f} MB")
    print(f"[RATIO] CSV / Active Delta = {csv_bytes / active_delta_bytes:.2f}x smaller")

    def query_csv():
        (
            spark.read.option("header", True)
            .csv(csv_path)
            .withColumn("month", F.substring("date", 1, 7))
            .withColumn("unit_sales_d", F.col("unit_sales").cast("double"))
            .groupBy("month", "store_nbr")
            .agg(F.count("*").alias("cnt"), F.sum("unit_sales_d").alias("total_units"))
            .collect()
        )

    def query_delta():
        (
            spark.table("silver.sales")
            .groupBy("month", "store_nbr")
            .agg(F.count("*").alias("cnt"), F.sum("unit_sales").alias("total_units"))
            .collect()
        )

    csv_min, csv_avg, csv_all = bench(query_csv, runs=3)
    dlt_min, dlt_avg, dlt_all = bench(query_delta, runs=3)
    print(f"[TIME] CSV   3 runs={[round(t,2) for t in csv_all]} | min={csv_min:.2f}s | avg={csv_avg:.2f}s")
    print(f"[TIME] Delta 3 runs={[round(t,2) for t in dlt_all]} | min={dlt_min:.2f}s | avg={dlt_avg:.2f}s")
    print(f"[SPEEDUP] Delta is {csv_avg / dlt_avg:.2f}x faster (avg)")

    print("\n============================================================")
    print("PART 2: BEFORE vs AFTER OPTIMIZE (month='2013-01')")
    print("============================================================")
    files_before = (
        spark.table("silver.sales")
        .filter(F.col("month") == "2013-01")
        .select(F.input_file_name())
        .distinct()
        .count()
    )

    def query_2013_01():
        (
            spark.table("silver.sales")
            .filter(F.col("month") == "2013-01")
            .groupBy("store_nbr")
            .agg(F.count("*").alias("cnt"), F.sum("unit_sales").alias("total_units"))
            .collect()
        )

    b_min, b_avg, b_all = bench(query_2013_01, runs=3)
    print(f"[BEFORE] 2013-01 files={files_before} | 3 runs={[round(t,2) for t in b_all]} | min={b_min:.2f}s | avg={b_avg:.2f}s")

    opt_res = spark.sql("OPTIMIZE silver.sales WHERE month = '2013-01'").collect()[0]
    metrics = opt_res["metrics"]
    print(
        f"[OPTIMIZE] filesRemoved={metrics['numFilesRemoved']} | filesAdded={metrics['numFilesAdded']}"
    )

    files_after = (
        spark.table("silver.sales")
        .filter(F.col("month") == "2013-01")
        .select(F.input_file_name())
        .distinct()
        .count()
    )
    a_min, a_avg, a_all = bench(query_2013_01, runs=3)
    print(f"[AFTER]  2013-01 files={files_after} | 3 runs={[round(t,2) for t in a_all]} | min={a_min:.2f}s | avg={a_avg:.2f}s")
    print(f"[COMPACT] File count: {files_before} -> {files_after} | Speedup: {b_avg / a_avg:.2f}x (avg)")

    print("\n============================================================")
    print("PART 3: ACCIDENTAL DELETE & TIME TRAVEL RECOVERY")
    print("============================================================")
    spark.sql("DROP TABLE IF EXISTS silver.demo_timetravel")
    spark.sql("CREATE TABLE silver.demo_timetravel USING DELTA AS SELECT * FROM silver.stores")
    v0_cnt = spark.table("silver.demo_timetravel").count()
    print(f"[VERSION 0] Created silver.demo_timetravel: {v0_cnt} rows")

    spark.sql("DELETE FROM silver.demo_timetravel WHERE city = 'Quito'")
    v1_cnt = spark.table("silver.demo_timetravel").count()
    print(f"[VERSION 1] After accidental DELETE WHERE city='Quito': {v1_cnt} rows")

    tt_cnt = spark.sql("SELECT count(*) AS cnt FROM silver.demo_timetravel VERSION AS OF 0").collect()[0]["cnt"]
    print(f"[TIME TRAVEL] Reading VERSION AS OF 0: {tt_cnt} rows (old data still intact!)")

    spark.sql("RESTORE TABLE silver.demo_timetravel TO VERSION AS OF 0")
    v2_cnt = spark.table("silver.demo_timetravel").count()
    print(f"[VERSION 2] After RESTORE TABLE TO VERSION AS OF 0: {v2_cnt} rows")

    print("[HISTORY] silver.demo_timetravel:")
    spark.sql("DESCRIBE HISTORY silver.demo_timetravel").select("version", "operation").show(truncate=False)

    assert v0_cnt == 54 and v1_cnt == 36 and tt_cnt == 54 and v2_cnt == 54
    print("[DEMO OK] All 3 Delta Lake demos passed 100%!")
    spark.stop()


if __name__ == "__main__":
    main()
