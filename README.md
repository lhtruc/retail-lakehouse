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

Thiết kế chi tiết và phân công nằm trong [CLAUDE.md](CLAUDE.md). Các job và `simulator` đang được viết.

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

| Trang | Địa chỉ |
|---|---|
| HDFS | http://localhost:9870 |
| Spark Master | http://localhost:8080 |
| Trino (tên đăng nhập bất kỳ) | http://localhost:8081 |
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
