# Giải thích project: Data Lakehouse cho chuỗi bán lẻ

Đồ án cuối kỳ môn Xử lý dữ liệu lớn, nhóm 3 người.
Đề tài: **Xây dựng Data Lakehouse hợp nhất dữ liệu batch và streaming cho chuỗi bán lẻ: Ứng dụng dự báo nhu cầu và lập kế hoạch nhân sự.**

Trọng tâm là pipeline chạy tốt, trọn vẹn. Kiến trúc và dữ liệu chiếm khoảng 70% điểm, nên model chỉ cần đơn giản, hợp lý.

## 1. Project giải quyết việc gì?

Câu hỏi chính: *"Thứ 7 tuần sau, 18h, cửa hàng số 5 cần mấy nhân viên?"*

1. Lưu dữ liệu bán hàng lớn trên nhiều node.
2. Làm sạch, tổng hợp số khách và lượng bán theo cửa hàng, theo ngày.
3. Dự báo số khách từng ngày trong 7 ngày tới.
4. Chia ra từng giờ, đổi ra số nhân viên cần, rồi xếp ca.

```text
Số khách dự báo trong ngày × tỷ lệ của giờ đó ÷ năng suất một người = số người cần (làm tròn lên)
Ví dụ: 4.000 × 8% ÷ 33 = 10 thu ngân
```

- Thu ngân (`cashier`): tính từ số khách. Bắt buộc làm.
- Nhân viên quầy, kệ hàng (`floor_staff`): tính tương tự từ lượng bán dự báo theo `family`. Làm khi còn thời gian.

Không làm: nhập hàng, tồn kho, doanh thu, lợi nhuận (dữ liệu không có giá), tối ưu ca phức tạp. Xếp ca chỉ cần đủ người mỗi giờ và không vượt giờ làm tối đa.

## 2. Năm lớp Lakehouse

| Lớp | Công cụ | Việc |
|---|---|---|
| Ingestion | Kafka 3.9.2, Spark | Kafka nhận `sales` và `transactions`. Spark đọc từ Kafka ghi vào bronze, và nạp các bảng danh mục nhỏ |
| Storage | HDFS (Hadoop 3.5.0), Parquet | Chia file thành block, lưu trên nhiều node |
| Metadata | Delta Lake 3.3.3, Hive Metastore 3.1.3 | Delta ghi nhật ký thay đổi của bảng. Metastore nhớ tên bảng nằm ở đường dẫn nào |
| API | Spark 3.5.7, Trino 484 | Spark xử lý nặng. Trino trả lời SQL nhanh |
| Consumption | Superset 6.0.0, dự báo, xếp ca | Nơi người dùng xem kết quả |

Spark standalone chia CPU và RAM của cụm cho các job: Spark Master nhận job, Spark Worker trên mỗi slave chạy executor. Không dùng YARN, vì cụm chỉ chạy Spark.

## 3. Luồng dữ liệu

```text
sales.csv, transactions.csv → Kafka (JSON) ─┐
                                            ├→ Spark → Bronze → Silver → Gold → Trino → Superset
Bảng danh mục (CSV nhỏ) → HDFS (landing) ───┘                              └→ Dự báo → Số người cần → Xếp ca
```

- Hai topic: `sales` và `transactions`, mỗi dòng CSV là một tin nhắn JSON.
- Đến 31/07/2017: gửi nhanh hết mức, theo từng tháng. 01–15/08/2017: gửi chậm, giả lập dữ liệu đang về. Chỉ khác tốc độ gửi, job đọc và các bảng phía sau giống hệt nhau.
- Bảng danh mục (`stores`, `items`, `holidays_events`, `oil`, `employees`) nhỏ và gần như không đổi, nên Spark đọc thẳng từ file.

| Mức | Nội dung |
|---|---|
| Bronze | Giữ nguyên dữ liệu gốc, kể cả dòng lỗi và dòng trùng. Chỉ thêm nguồn (file, hoặc topic, partition, offset) và giờ nạp |
| Silver | Tách JSON, ép kiểu, bỏ trùng, xử lý giá trị thiếu và sai, dựng lịch cửa hàng |
| Gold | Bảng dùng ngay: số liệu tổng hợp, đầu vào cho model, kết quả dự báo và xếp ca |

Bronze/silver/gold là mức chất lượng dữ liệu, không phải 5 lớp ở mục 2.

### Bảng đề xuất (cả nhóm chưa chốt tên và cột)

Bronze: mỗi nguồn một bảng, cùng tên với nguồn.

| Bảng silver | Việc |
|---|---|
| `sales` | Ép kiểu, bỏ trùng theo `id` bằng `MERGE`, đánh dấu hàng trả lại, giữ `onpromotion` trống là "không rõ", chia theo tháng |
| `transactions` | Bỏ trùng theo cửa hàng–ngày, đánh dấu ngày thiếu hoặc bất thường, không điền 0 |
| `store_calendar` | Mỗi cửa hàng–ngày đúng 1 dòng: lễ quốc gia, vùng (theo `state`), địa phương (theo `city`), ngày bị dời, làm bù |
| `oil` | Đủ mọi ngày, thiếu thì lấy giá gần nhất trước đó |
| `stores`, `items`, `employees` | Ép kiểu, kiểm tra khóa không trùng |
| `quarantine` | Dòng lỗi kèm lý do, không xóa |

| Bảng gold | Dùng cho |
|---|---|
| `visits_daily`, `sales_daily`, `promo_effect` | Dashboard |
| `visit_features` | Đầu vào model |
| `visit_forecast`, `forecast_metrics` | Kết quả và độ chính xác dự báo |
| `hour_share` | Tỷ lệ khách từng giờ, ngày thường và cuối tuần |
| `staffing_need`, `shift_schedule` | Số người cần từng giờ, lịch ca |

Bảng gold chỉ giữ `employee_id`, không chứa tên hay số điện thoại.

Kiểm tra cuối job silver: số dòng bronze = silver + quarantine + số dòng trùng đã bỏ.

## 4. Dữ liệu

Nguồn chính: [Corporación Favorita Grocery Sales Forecasting](https://www.kaggle.com/c/favorita-grocery-sales-forecasting/data), chuỗi siêu thị ở Ecuador, 54 cửa hàng, từ 01/01/2013 đến 15/08/2017. Lấy toàn bộ giai đoạn này.

| File trong `raw-data/` | Nội dung |
|---|---|
| `sales.csv` | Số lượng bán từng món, từng cửa hàng, từng ngày (125.497.040 dòng, ~5 GB). Là file `train.csv` gốc, chỉ đổi tên |
| `transactions.csv` | Số hóa đơn mỗi ngày của từng cửa hàng (83.488 dòng) |
| `stores.csv` | Thành phố, tỉnh, loại cửa hàng |
| `items.csv` | 4.100 món, thuộc 337 `class`, 33 `family` |
| `holidays_events.csv` | Ngày lễ, sự kiện |
| `oil.csv` | Giá dầu |

`test.csv` và `sample_submission.csv` không dùng. Không đưa `raw-data/` lên GitHub.

Dự báo 16–22/08/2017. Độ chính xác đo trên các ngày trước đó, vì dữ liệu dừng ở 15/08.

### Đặc điểm cần nhớ

- `unit_sales` là **số lượng**, không phải tiền. Có số lẻ (hàng cân) và số âm (hàng trả lại, 7.795 dòng).
- `sales` không trùng khóa (ngày, cửa hàng, món). Món không bán được thì không có dòng, không phải dòng bằng 0.
- `onpromotion` trống toàn bộ trước 01/04/2014, khoảng 21,7 triệu dòng.
- `transactions` thiếu 118 cửa hàng–ngày dù `sales` vẫn có bán, 109 trong số đó rơi vào 02–04/01/2016.
- `holidays_events` có ngày nhiều hơn 1 dòng, nối thẳng sẽ nhân đôi dữ liệu.
- `transferred = True` nghĩa là hôm đó làm việc bình thường, ngày nghỉ thật ở dòng `Transfer`.
- `oil` không có giá ở 525/1.688 ngày.
- `class` chỉ là mã nhãn, không phải số đo.

### Phần giả định

| Giả định | Lấy từ |
|---|---|
| Tỷ lệ khách từng giờ (8h–22h), ngày thường và cuối tuần | [Complete Journey](https://cran.r-project.org/web/packages/completejourney/vignettes/completejourney.html) (Mỹ, 2017). Giờ gốc có vẻ là UTC nên đã đổi sang giờ miền Đông Mỹ |
| Năng suất thu ngân: 30–35 khách/giờ | [Siêu thị Ba Lan, Antczak & Weron 2019](https://www.mdpi.com/2306-5729/4/2/67), CC-BY-NC. Số đo khoảng 43 khi làm liên tục, nên lấy thấp hơn |
| Năng suất nhân viên quầy, kệ hàng | Tự đặt, để thành tham số |
| Bảng nhân viên | Giả lập toàn bộ, số người tỷ lệ với lượng khách của cửa hàng |

Hai bộ ngoài chỉ dùng để lấy tỷ lệ, không nạp vào Lakehouse và không đưa lên GitHub.

Cột bảng nhân viên: `employee_id`, `store_nbr`, `full_name`, `gender`, `birth_date`, `phone`, `role`, `productivity`, `hourly_wage`, `max_hours_week`, `hire_date`, `status`.

Báo cáo phải ghi rõ: số khách suy ra từ số hóa đơn nên không tính người vào mà không mua, còn số theo giờ, nhân viên và năng suất là giả định.

## 5. Các container

Cả cụm chạy bằng Docker trên một máy. Mỗi thành viên chạy một bản đầy đủ trên máy của mình.

| Container | Vai trò | Mở trên máy |
|---|---|---|
| `master` | NameNode + Spark Master, nơi gõ `spark-submit` | HDFS http://localhost:9870, Spark http://localhost:8080 |
| `slave1`, `slave2`, `slave3` | DataNode + Spark Worker | Không |
| `metastore` | Danh bạ bảng | Không |
| `trino` | Truy vấn SQL | http://localhost:8081 |
| `kafka` | Hàng đợi sự kiện | Không |
| `superset` | Dashboard, đăng nhập `admin` / `admin` | http://localhost:8089 |

Delta Lake không phải container. Nó là thư viện trong Spark và Trino, cộng với thư mục `_delta_log` cạnh dữ liệu trên HDFS.

Trong code, các container gọi nhau bằng tên: `hdfs://master:8020`, `kafka:9092`, `thrift://metastore:9083`. Không dùng `localhost`.

## 6. Thư mục

```text
docker-compose.yml     khai báo 8 container
docker/hadoop/         image Hadoop + Spark, cấu hình HDFS, Spark
docker/hive/           cấu hình Metastore
docker/trino/          kết nối Trino với bảng Delta
docker/superset/       image Superset có driver Trino
jobs/                  code Spark
notebooks/             khám phá dữ liệu
raw-data/              CSV gốc, chỉ nằm trên máy
```

## 7. Lệnh hay dùng

| Lệnh | Tác dụng |
|---|---|
| `docker compose up -d --build` | Bật lần đầu, hoặc sau khi sửa Dockerfile hay cấu hình |
| `docker compose ps -a` | Xem container nào đang chạy |
| `docker compose exec master spark-submit /opt/jobs/test_stack.py` | Kiểm tra Kafka, Spark, Delta, Metastore |
| `docker compose logs --tail 50 trino` | Xem log của một container |
| `docker compose stop` / `start` | Nghỉ / làm tiếp, giữ dữ liệu |
| `docker compose down -v` | **Xóa toàn bộ dữ liệu HDFS**, chỉ dùng khi muốn làm lại từ đầu |

## 8. Phân công

| | Người 1: Ingestion + Storage | Người 2: Metadata + Xử lý | Người 3: API + Consumption |
|---|---|---|---|
| Phụ trách | HDFS, cụm Spark, Kafka, bronze | Delta, Metastore, silver | Trino, Superset, gold |
| Dữ liệu | Gửi CSV vào Kafka, đọc ra bronze, nạp bảng danh mục | `sales`, `transactions`, `store_calendar`, `quarantine`, sinh bảng nhân viên | Khách và lượng bán theo ngày, khuyến mãi |
| Bài toán | Bảng đặc trưng (`visit_features`), model dự báo | Tính số người cần, xếp ca | Dashboard, hiệu quả khuyến mãi |
| Số đo | 1, 2, 3 executor | CSV so với Delta, `OPTIMIZE` | Trino so với Spark SQL |
| Demo | Tắt 1 slave, dữ liệu vẫn đọc được | Xóa nhầm, đọc lại bản cũ | Spark ghi, Trino đọc ngay |
| Báo cáo | Lưu trữ, nạp dữ liệu, dự báo | Delta, xử lý, xếp ca | Truy vấn, dashboard |

Người 1 nạp trước 1 tháng vào bronze để hai người kia có dữ liệu viết code. Trong lúc chờ model, Người 2 viết phần xếp ca với số tạm "giống tuần trước".

Cả ba đều phải chạy và giải thích được toàn bộ luồng.

## 9. Trạng thái

- [x] Dựng và nối 8 container trên một máy
- [x] Tải Favorita, kiểm tra chất lượng dữ liệu
- [x] Chốt bài toán và luồng dữ liệu
- [ ] Chốt tên bảng, tên cột của bronze, silver, gold
- [ ] Chỉnh cấu hình Kafka, mount `raw-data/`, tạo hai topic
- [ ] Gửi 1 tháng vào Kafka, ghi ra bronze, đo thời gian và dung lượng
- [ ] Nạp các bảng danh mục
- [ ] Gửi hết các tháng
- [ ] Sinh bảng nhân viên, bảng `hour_share`
- [ ] Silver, gold
- [ ] Dự báo
- [ ] Tính số người cần, xếp ca
- [ ] Dashboard
- [ ] Giả lập dữ liệu đang về 01–15/08/2017
- [ ] Số đo kiến trúc, ba phần demo
- [ ] Báo cáo `.docx`

Còn thiếu trước khi viết job: Kafka còn để mặc định (topic 1 partition, xóa tin nhắn sau 7 ngày), container `master` chưa mount `raw-data/`, image Spark chưa có `numpy` và `pandas` (`pyspark.ml` cần `numpy`).

## 10. Quy ước

- Mọi job viết bằng PySpark, không dùng Scala. Ưu tiên hàm có sẵn của DataFrame, hạn chế Python UDF vì chậm.
- Không tự đổi phiên bản công cụ. Delta 3.3.2 lỗi khi ghi đè bảng trên Spark 3.5.7. Hive Metastore 4 có báo cáo lỗi với Spark 3.5.
- Tên Docker network không có dấu `_`.
- Job nặng chạy theo từng tháng, lỗi tháng nào chạy lại tháng đó. Docker trên máy đã kiểm tra chỉ có 7,4 GB RAM.
- Gửi lại một tháng vào Kafka sẽ tạo dòng trùng ở bronze. Silver phải bỏ trùng được, không sửa bronze.
- Dự báo phải chia train/test theo thời gian, và so với cách đoán "giống cùng thứ tuần trước".
- Dữ liệu giả lập dùng seed cố định để ba máy ra kết quả giống nhau.
