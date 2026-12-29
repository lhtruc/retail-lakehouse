"""Nạp CSV từ /landing/favorita vào bronze.

Ví dụ: spark-submit batch.py stores items
"""
import sys

from pyspark.sql import SparkSession, functions as F

LANDING = "/landing/favorita"
CUTOFF = "2016-08-01"  # trước ngày này là batch, từ ngày này là Kafka
STREAMED = ("sales", "transactions")  # hai bảng nhận dữ liệu từ cả hai nhánh


def read(spark, table):
    return spark.read.option("header", True).csv(f"{LANDING}/{table}.csv")


def transform(df, table):
    df = df.withColumn("source", F.input_file_name()).withColumn("ingested_at", F.current_timestamp())
    if table == "sales":
        df = df.withColumn("month", F.substring("date", 1, 7))
    return df


def write(df, table):
    writer = df.write.format("delta").mode("overwrite")
    if table in STREAMED:
        # Chỉ ghi đè phần cũ, không đụng phần từ Kafka
        writer = writer.option("replaceWhere", f"date < '{CUTOFF}'")
    if table == "sales":
        writer = writer.partitionBy("month")
    writer.saveAsTable(f"bronze.{table}")


spark = SparkSession.builder.appName("bronze-batch").getOrCreate()
spark.sql("CREATE DATABASE IF NOT EXISTS bronze")

for table in sys.argv[1:]:
    write(transform(read(spark, table), table), table)
    print(table, spark.table(f"bronze.{table}").count())
