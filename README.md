# Retail Lakehouse

Data Lakehouse cho chuỗi bán lẻ: dự báo lượng khách và xếp ca nhân viên.

## Stack

| Lớp | Công cụ | Phiên bản |
|---|---|---|
| Ingestion | Kafka (lượt khách) | 3.9.2 |
| Ingestion | Spark batch (các file CSV Favorita) | 3.5.7, Scala 2.12, Java 17 |
| Storage | HDFS, file Parquet | Hadoop 3.5.0 |
| Metadata | Delta Lake (transaction log) | 3.3.3 |
| Metadata | Hive Metastore (tên bảng -> đường dẫn) | 3.1.3 |
| API | Spark (chạy trên YARN), Trino | 3.5.7, 484 |
| Quản lý tài nguyên | YARN | Hadoop 3.5.0 |
| Consumption | Superset, dự báo, xếp ca | 6.0.0 |

Tất cả chạy bằng Docker.

## Dữ liệu

Nguồn: [Corporación Favorita Grocery Sales Forecasting](https://www.kaggle.com/c/favorita-grocery-sales-forecasting/data) (Kaggle), chuỗi siêu thị ở Ecuador, 54 cửa hàng. Tải về, giải nén, rồi đặt các file CSV ngay trong `raw-data/`, không có thư mục con. **Đổi tên `train.csv` thành `sales.csv`.**

```text
raw-data/
  sales.csv            doanh số từng món, từng cửa hàng, từng ngày (~125 triệu dòng, ~5 GB)
  transactions.csv     số hóa đơn mỗi ngày của từng cửa hàng
  stores.csv           thành phố, loại cửa hàng
  items.csv            nhóm hàng
  holidays_events.csv  ngày lễ, sự kiện
  oil.csv              giá dầu
```

`test.csv` và `sample_submission.csv` chỉ dùng để nộp bài Kaggle, project không cần.

Phần giả lập, vì không có dữ liệu thật công khai:

- Số khách theo giờ: chia số hóa đơn thật trong ngày ra từng giờ.
- Nhân viên: vai trò, giờ làm tối đa, lương giờ.

Không đưa `raw-data/` lên GitHub.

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
| YARN | http://localhost:8088 |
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
- Spark trên YARN: driver và NodeManager phải cùng phiên bản Python, nên dùng chung một image.
- Cả stack đã chạy thử cùng nhau trên Linux bằng `jobs/test_stack.py`.
