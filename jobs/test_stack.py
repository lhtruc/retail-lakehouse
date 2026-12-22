"""Kiểm tra cả luồng: Kafka -> Spark (YARN) -> Delta trên HDFS -> Hive Metastore."""
from pyspark.sql import SparkSession, functions as F

KAFKA = "kafka:9092"
TOPIC = "test_luot_khach"
TABLE = "test.luot_khach"

spark = SparkSession.builder.appName("test-stack").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

# 1. Gửi 1000 lượt khách giả vào Kafka
su_kien = spark.range(1000).select(
    F.to_json(F.struct((F.col("id") % 10).alias("store_id"), (F.col("id") % 24).alias("gio"))).alias("value")
)
su_kien.write.format("kafka").option("kafka.bootstrap.servers", KAFKA).option("topic", TOPIC).save()

# 2. Đọc phần mới từ Kafka, ghi vào bảng Delta. Checkpoint nhớ đã đọc tới đâu
spark.sql("CREATE DATABASE IF NOT EXISTS test")
luong = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", KAFKA)
    .option("subscribe", TOPIC)
    .option("startingOffsets", "earliest")
    .load()
    .select(F.from_json(F.col("value").cast("string"), "store_id INT, gio INT").alias("e"), "timestamp")
    .select("e.*", "timestamp")
)
(
    luong.writeStream.format("delta")
    .option("checkpointLocation", "/checkpoints/test_luot_khach")
    .trigger(availableNow=True)
    .toTable(TABLE)
    .awaitTermination()
)

# 3. Số dòng trong bảng phải bằng số sự kiện trong Kafka
trong_kafka = (
    spark.read.format("kafka").option("kafka.bootstrap.servers", KAFKA).option("subscribe", TOPIC).load().count()
)
trong_bang = spark.table(TABLE).count()
spark.sql(f"DESCRIBE HISTORY {TABLE}").select("version", "operation").show()
print(f"Kafka: {trong_kafka} su kien, bang Delta: {trong_bang} dong")
assert trong_kafka == trong_bang
print("OK, dang chay tren:", spark.sparkContext.master)
spark.stop()
