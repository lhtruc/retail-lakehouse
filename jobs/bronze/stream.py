"""Đọc tin từ Kafka, ghi thêm vào bronze.

Ví dụ: spark-submit stream.py sales          đọc hết tin đang có rồi dừng
       spark-submit stream.py sales --live   chạy mãi, có tin mới là ghi
"""
import argparse

from pyspark.sql import SparkSession, functions as F

KAFKA = "kafka:9092"
CHECKPOINTS = "/checkpoints"
MAX_PER_BATCH = 3_000_000  # mỗi lượt đọc tối đa bấy nhiêu tin, để không hết RAM

# Các trường trong JSON, đều để dạng chữ như batch. Ép kiểu là việc của silver
SCHEMAS = {
    "sales": "id STRING, date STRING, store_nbr STRING, item_nbr STRING, unit_sales STRING, onpromotion STRING",
    "transactions": "date STRING, store_nbr STRING, transactions STRING",
}


def read(spark, table):
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA)
        .option("subscribe", table)
        .option("startingOffsets", "earliest")  # chỉ dùng cho lần chạy đầu, sau đó theo checkpoint
        .option("maxOffsetsPerTrigger", MAX_PER_BATCH)
        .load()
    )


def transform(df, table):
    df = df.select(
        F.from_json(F.col("value").cast("string"), SCHEMAS[table]).alias("row"),
        F.concat_ws("/", F.lit("kafka:" + table), "partition", "offset").alias("source"),
    ).select("row.*", "source", F.current_timestamp().alias("ingested_at"))
    if table == "sales":
        df = df.withColumn("month", F.substring("date", 1, 7))
    return df


def write(df, table, live):
    writer = (
        df.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", f"{CHECKPOINTS}/bronze_{table}")
    )
    if table == "sales":
        writer = writer.partitionBy("month")
    if live:
        writer = writer.trigger(processingTime="10 seconds")
    else:
        writer = writer.trigger(availableNow=True)
    writer.toTable(f"bronze.{table}").awaitTermination()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("table", choices=list(SCHEMAS))
    parser.add_argument("--live", action="store_true", help="chạy mãi thay vì đọc hết rồi dừng")
    args = parser.parse_args()

    spark = SparkSession.builder.appName(f"bronze-stream-{args.table}").getOrCreate()
    write(transform(read(spark, args.table), args.table), args.table, args.live)
    print(args.table, spark.table(f"bronze.{args.table}").count())


main()
