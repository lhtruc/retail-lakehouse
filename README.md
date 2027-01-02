# Retail Lakehouse

Data Lakehouse cho chuỗi bán lẻ: dự báo lượng khách và xếp ca nhân viên.

## Stack

| Lớp | Công cụ | Phiên bản |
|---|---|---|
| Ingestion | Kafka (dữ liệu từ 01/08/2016) | 3.9.2 |
| Ingestion | Spark batch (dữ liệu cũ), Spark Streaming (đọc Kafka) | 3.5.7, Scala 2.12, Java 17 |
| Storage | HDFS, file Parquet | Hadoop 3.5.0 |
| Metadata | Delta Lake (transaction log) | 3.3.3 |
| Metadata | Hive Metastore (tên bảng -> đường dẫn) | 3.1.3 |
| API | Spark, Trino | 3.5.7, 484 |
| Quản lý tài nguyên | Spark standalone (Master, Worker) | 3.5.7 |
| Consumption | Superset, dự báo, xếp ca | 6.0.0 |

Tất cả chạy bằng Docker.

## Dữ liệu

Nguồn: [Corporación Favorita Grocery Sales Forecasting](https://www.kaggle.com/c/favorita-grocery-sales-forecasting/data) (Kaggle), chuỗi siêu thị ở Ecuador, 54 cửa hàng. Tải về, giải nén, rồi đặt các file CSV ngay trong `raw-data/`, không có thư mục con. **Đổi tên `train.csv` thành `sales.csv`.**

```text
raw-data/
  sales.csv            số lượng bán từng món, từng cửa hàng, từng ngày (~125 triệu dòng, ~5 GB)
  transactions.csv     số hóa đơn mỗi ngày của từng cửa hàng
  stores.csv           thành phố, loại cửa hàng
  items.csv            nhóm hàng
  holidays_events.csv  ngày lễ, sự kiện
  oil.csv              giá dầu
```

`test.csv` và `sample_submission.csv` chỉ dùng để nộp bài Kaggle, project không cần. Không đưa `raw-data/` lên GitHub.

Lượng bán và số hóa đơn theo ngày là dữ liệu thật. Phần giả định, vì Favorita không có:

- Tỷ lệ khách từng giờ trong ngày.
- Nhân viên: thông tin cá nhân, vai trò, năng suất, lương giờ.

## Luồng dữ liệu

```text
Trước 01/08/2016: CSV → HDFS → Spark batch ───────────────────┐
                                                              ├→ Bronze → Silver → Gold → Trino → Superset
Từ 01/08/2016:    simulator → Kafka → Spark Streaming ────────┘                     └→ Dự báo → Số người cần → Xếp ca
```

- **Batch:** dữ liệu 01/01/2013 – 31/07/2016, giống lúc chuyển dữ liệu từ hệ thống cũ sang.
- **Streaming:** dữ liệu 01/08/2016 – 15/08/2017, do `simulator` đóng vai cửa hàng gửi báo cáo cuối ngày vào Kafka.
- **Airflow** (gắn sau cùng): tự chạy các job batch đúng thứ tự.
- **Bảng nhỏ** (cửa hàng, món hàng, ngày lễ, giá dầu, nhân viên) nạp bằng batch.

Thiết kế chi tiết và phân công nằm trong [CLAUDE.md](CLAUDE.md).

## Thư mục

Code chia theo chặng dữ liệu. Silver và gold: mỗi bảng một file, tên file là tên bảng.

```text
docker/       cấu hình các container
simulator/    giả lập cửa hàng gửi dữ liệu vào Kafka
jobs/         job Spark: bronze/, silver/, gold/, forecast/, staffing/
dags/         thứ tự chạy job cho Airflow (chưa có)
notebooks/    khám phá dữ liệu, không chứa code chạy thật
docs/         ảnh, tài liệu
raw-data/     CSV gốc, không đưa lên GitHub
```

Ai làm phần nào thì tạo thư mục phần đó. Chi tiết từng file ở mục 6 của [CLAUDE.md](CLAUDE.md).

## Chạy

Cần Docker Desktop (Windows/Mac) hoặc Docker Engine (Linux), nên có khoảng 10 GB RAM trống. Gõ ở thư mục gốc của project.

```bash
docker compose up -d --build
```

Lần đầu lâu vì phải tải image. Đợi thêm khoảng 1 phút cho các service khởi động, rồi chạy thử cả luồng:

```bash
docker compose exec master spark-submit /opt/jobs/test_stack.py
```

```bash
docker compose exec trino trino --execute "SELECT count(*) FROM delta.test.luot_khach"
```

## Nạp dữ liệu cũ vào bronze (batch)

Làm sau khi đã đặt các file CSV vào `raw-data/` theo mục Dữ liệu. Vào container `master`:

```bash
docker compose exec master bash
```

Các lệnh dưới đây gõ **trong container**. Đưa CSV lên HDFS (`transactions` chỉ lấy phần trước 01/08/2016, phần sau sẽ đi qua Kafka):

```bash
cd /opt/raw-data
hdfs dfs -mkdir -p /landing/favorita
hdfs dfs -put -f stores.csv items.csv holidays_events.csv oil.csv /landing/favorita/
awk -F, 'NR==1 || $1 < "2016-08-01"' transactions.csv | hdfs dfs -put -f - /landing/favorita/transactions.csv
```

Chạy job, `2>/dev/null` để ẩn log của Spark:

```bash
spark-submit /opt/jobs/bronze/batch.py stores items holidays_events oil transactions 2>/dev/null
```

Phải ra đúng các số này:

```text
stores 54
items 4100
holidays_events 350
oil 1218
transactions 63517
```

Không hiện số nào thì bỏ `2>/dev/null` rồi chạy lại để xem lỗi. Gõ `exit` để thoát container.

Đọc bảng bằng Spark với tên `bronze.stores`, bằng Trino hoặc Superset với tên `delta.bronze.stores`. Mọi cột đều là chữ, ép kiểu ở silver.

Bảng `sales` nạp riêng vì lớn, mất khoảng 5 phút. Cũng gõ trong `master`:

```bash
awk -F, 'NR==1 || $2 < "2016-08-01"' /opt/raw-data/sales.csv | hdfs dfs -D dfs.replication=1 -put -f - /landing/favorita/sales.csv
spark-submit /opt/jobs/bronze/batch.py sales 2>/dev/null
```

Phải ra `sales 86672216`. File CSV chỉ lưu 1 bản trên HDFS cho đỡ tốn ổ đĩa, vì bản gốc vẫn còn trong `raw-data/`.

## Nạp dữ liệu từ 01/08/2016 qua Kafka (streaming)

Làm sau phần batch. Tạo hai topic, gõ **ngoài container**, bằng PowerShell:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --topic sales --partitions 3
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --topic transactions --partitions 3
```

`simulator` gửi dữ liệu vào Kafka. **Mỗi lệnh chỉ chạy một lần**, gửi lại sẽ tạo dòng trùng ở bronze:

```bash
docker compose run --rm simulator --topic transactions --start 2016-08-01 --end 2017-07-31
docker compose run --rm simulator --topic sales --start 2016-08-01 --end 2017-07-31
```

Dừng ở 31/07/2017, vì 01–15/08/2017 để dành lúc demo. Xem topic ở http://localhost:8090: `transactions` có 19.161 tin, `sales` có 37.253.856 tin.

Đọc Kafka ghi vào bronze, gõ trong `master`:

```bash
spark-submit /opt/jobs/bronze/stream.py transactions 2>/dev/null
spark-submit /opt/jobs/bronze/stream.py sales 2>/dev/null
```

Phải ra `transactions 82678` và `sales 123926072`. Job đọc hết tin rồi tự dừng. Bị ngắt giữa chừng thì chạy lại đúng lệnh đó, nó làm tiếp từ chỗ dở. Không xóa `/checkpoints` hay topic.

Nạp streaming xong thì không cần chạy lại batch.

## Làm sạch ra silver

Từ bước này trở đi Spark cần nhiều RAM, nên tắt Trino trước. Chạy xong gold thì bật lại bằng `docker compose start trino`.

```bash
docker compose stop trino
docker compose exec master bash
```

Các lệnh dưới đây gõ **trong container**. Năm bảng nhỏ, chạy đúng thứ tự:

```bash
for t in stores items oil store_calendar transactions; do
  spark-submit /opt/jobs/silver/$t.py 2>/dev/null || break
done
```

Bảng `sales`, đủ 55 tháng, mất hơn 1 giờ:

```bash
spark-submit --conf spark.sql.optimizer.windowGroupLimitThreshold=-1 /opt/jobs/silver/sales.py 2>/dev/null
```

Dòng cuối phải ra `123926072`. `--conf` tránh lỗi hết bộ nhớ, đã gặp ở tháng 2014-09 với bản `sales.py` trước ngày 02/01/2027.

Bị ngắt giữa chừng thì chạy tiếp từ tháng còn thiếu, thêm ví dụ `--start-month 2014-10` vào sau `sales.py`. Chỉ chạy một tháng thì dùng `--month 2014-10`. Không chạy lại từ đầu, vì sẽ gộp mất 200 file nhỏ của tháng 2013-01 dùng cho demo `OPTIMIZE`.

## Tổng hợp ra gold

Cũng gõ trong `master`, mỗi tháng chạy 3 job:

```bash
conf="--conf spark.cores.max=4 --conf spark.executor.cores=2 --conf spark.sql.shuffle.partitions=6"
for m in 2017-06 2017-07; do
  for job in visits_daily sales_daily promo_effect; do
    spark-submit $conf /opt/jobs/gold/$job.py --month $m 2>/dev/null || break 2
  done
done
```

Mỗi tháng mất khoảng 4 phút, phần lớn là thời gian bật Spark. Tháng nào chạy rồi thì chạy lại cũng không trùng dòng.

Cấu hình trên dùng 2 executor, mỗi cái 2 core và 1 GB RAM. Đừng tăng RAM executor lên 1,5 GB: chạy ngắn thì nhanh hơn, nhưng chạy lâu thì Docker 7,6 GB hết bộ nhớ.

## Dự báo số khách

```bash
spark-submit /opt/jobs/forecast/visits/visit_features.py --today 2017-07-31
spark-submit /opt/jobs/forecast/visits/visit_forecast.py --today 2017-07-31
```

Chi tiết và độ chính xác nằm trong [jobs/forecast/visits/README.md](jobs/forecast/visits/README.md).

## Địa chỉ và lệnh hay dùng

| Trang | Địa chỉ |
|---|---|
| HDFS | http://localhost:9870 |
| Spark Master | http://localhost:8080 |
| Trino (tên đăng nhập bất kỳ) | http://localhost:8081 |
| Giao diện Kafka | http://localhost:8090 |
| Superset (`admin` / `admin`) | http://localhost:8089 |

| Lệnh | Tác dụng |
|---|---|
| `docker compose ps -a` | Xem service nào đang chạy |
| `docker compose logs --tail 50 metastore` | Xem log của một service |
| `docker compose down` | Tắt, giữ dữ liệu |
| `docker compose down -v` | Tắt và **xóa toàn bộ dữ liệu** |

## Lưu ý về phiên bản

- Không dùng Delta 3.3.2: lỗi khi ghi đè bảng trên Spark 3.5.7.
- Không dùng Hive Metastore 4 với Spark 3.5: có báo cáo lỗi `Invalid method name: get_table`.
- Tên Docker network không có dấu `_`: tránh lỗi hostname ở Hive client.
- Spark: driver và Worker phải cùng phiên bản Python, nên dùng chung một image.
- Cả stack đã chạy thử cùng nhau trên Linux và Windows bằng `jobs/test_stack.py`.
