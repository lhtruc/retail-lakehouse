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
| Ingestion | Kafka 3.9.2, Spark | Spark nạp dữ liệu cũ và bảng danh mục theo lô. Kafka nhận dữ liệu mới từ 01/08/2016, Spark Streaming đọc ra bronze |
| Storage | HDFS (Hadoop 3.5.0), Parquet | Chia file thành block, lưu trên nhiều node |
| Metadata | Delta Lake 3.3.3, Hive Metastore 3.1.3 | Delta ghi nhật ký thay đổi của bảng. Metastore nhớ tên bảng nằm ở đường dẫn nào |
| API | Spark 3.5.7, Trino 484 | Spark xử lý nặng. Trino trả lời SQL nhanh |
| Consumption | Superset 6.0.0, dự báo, xếp ca | Nơi người dùng xem kết quả |

Spark standalone chia CPU và RAM của cụm cho các job: Spark Master nhận job, Spark Worker trên mỗi slave chạy executor. Không dùng YARN, vì cụm chỉ chạy Spark.

**Airflow (chưa cài, gắn sau cùng)** điều phối các job batch: chạy đúng thứ tự silver → gold → dự báo → xếp ca, tự thử lại khi lỗi. Nó chỉ gọi `spark-submit`, không xử lý dữ liệu. Job đọc Kafka chạy liên tục nên không giao cho Airflow. Chỉ gắn khi các job đã chạy tay được, và phải xem lại RAM trước.

## 3. Luồng dữ liệu

Tình huống: chuỗi siêu thị đưa hệ thống vào chạy từ **01/08/2016**, đến nay được hơn 1 năm. Dữ liệu trước đó được chuyển sang một lần, dữ liệu từ ngày đó chảy về qua Kafka.

```text
Trước 01/08/2016: CSV → HDFS (landing) → Spark batch ──────────────┐
                                                                   ├→ Bronze → Silver → Gold → Trino → Superset
Từ 01/08/2016:    simulator → Kafka (JSON) → Spark Streaming ──────┘                     └→ Dự báo → Số người cần → Xếp ca
```

| Nhánh | Số dòng `sales` | Số dòng `transactions` | Ngoài thực tế là |
|---|---|---|---|
| Batch, 01/01/2013–31/07/2016 | 86.672.216 | 63.517 | Chuyển dữ liệu từ hệ thống cũ |
| Kafka gửi nhanh, 01/08/2016–31/07/2017 | 37.253.856 | 19.161 | Cửa hàng gửi báo cáo cuối ngày |
| Kafka gửi chậm lúc demo, 01–15/08/2017 | 1.570.968 | 810 | Như trên |

**Mốc thời gian đã chốt: coi như hôm nay là 31/07/2017.**

| Từ ngày | Đến ngày | Làm gì |
|---|---|---|
| 01/01/2013 | 31/07/2017 | Dữ liệu chính: nạp, làm sạch, gold, dashboard, model, đo đạc. Bronze phải có `sales` 123.926.072 dòng, `transactions` 82.678 dòng |
| 01/08/2017 | 07/08/2017 | Dự báo và xếp ca trước demo |
| 01/08/2017 | 15/08/2017 | Chỉ gửi qua Kafka lúc demo, **không nạp trước**. Nạp xong thì so dự báo 01–07/08 với số thật |
| 16/08/2017 | 22/08/2017 | Dự báo thêm sau demo, không có số thật để so |

- Mốc 01/08/2016 là tham số của job batch và `simulator`.
- Hai nhánh ghi vào cùng các bảng bronze, không chồng ngày nhau. `sales` và `transactions` đều chia theo mốc này.
- `simulator` là chương trình Python thường, đóng vai máy ở cửa hàng nên **đứng ngoài cụm**: đọc CSV trong `raw-data/`, đổi mỗi dòng thành một tin JSON, gửi vào topic `sales` hoặc `transactions`, `key` là `store_nbr`. Có tham số khoảng ngày và tốc độ.
- Mỗi tin là một dòng trong báo cáo cuối ngày của cửa hàng, không phải từng lượt quét mã. Favorita không có giờ bán.
- Không đưa dữ liệu từ 01/08/2016 lên HDFS rồi mới gửi vào Kafka, vì như vậy là đi vòng.
- Bảng danh mục (`stores`, `items`, `holidays_events`, `oil`, `employees`) nhỏ và gần như không đổi, nên nạp bằng batch.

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

Model dự báo số khách: học trên 01/01/2013–03/07/2017, kiểm tra trên 04–31/07/2017 (4 tuần), rồi học lại trên toàn bộ trước khi dự báo 01–07/08/2017. Giữ lại dự báo cũ để so với số thật sau demo. Không dùng giá dầu của ngày cần dự báo, vì lúc đó chưa biết.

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

Code chia theo chặng dữ liệu. Silver và gold: mỗi bảng một file, tên file là tên bảng. Ai làm phần nào thì tạo thư mục phần đó.

```text
docker-compose.yml     khai báo các container
docker/                cấu hình Hadoop + Spark, Metastore, Trino, Superset
simulator/             đóng vai cửa hàng, đứng ngoài cụm (Người 1)
jobs/
  common/              dùng chung: tạo Spark, đường dẫn, mốc 01/08/2016
  bronze/              batch.py, stream.py (Người 1)
  silver/              sales.py, transactions.py, store_calendar.py... (Người 2)
  gold/                visits_daily.py, sales_daily.py... (Người 3)
  forecast/visits/     visit_features.py, visit_forecast.py (Người 1)
  forecast/            sales_family.py (Người 2)
  staffing/            employees.py, staffing_need.py, shift_schedule.py (Người 2)
dags/                  thứ tự chạy job cho Airflow, làm sau cùng (Người 1)
tests/                 chỉ cho logic khó: lịch cửa hàng, tính số người
notebooks/             khám phá dữ liệu, không chứa code chạy thật
docs/                  ảnh, tài liệu
raw-data/              CSV gốc, chỉ nằm trên máy
```

Trên HDFS:

```text
/landing/favorita/                          file CSV chờ nạp
/warehouse/bronze.db, silver.db, gold.db    bảng Delta
/checkpoints/<tên job>/                     mỗi job streaming một thư mục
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

### Chạy Spark trên Docker ít RAM

Lệnh đầy đủ nằm trong README. Rút ra từ lần chạy đủ 55 tháng với Docker 7,6 GB:

- Tắt Trino khi chạy silver, gold: `docker compose stop trino`. Chạy cùng lúc thì Trino bị tắt vì hết RAM.
- `silver/sales.py` nên thêm `--conf spark.sql.optimizer.windowGroupLimitThreshold=-1`. Tối ưu này bắt một executor sắp xếp cả tháng dữ liệu trước khi chia ra các máy, từng làm hết bộ nhớ ở tháng 2014-09 (bản `sales.py` trước ngày 02/01/2027).
- Gold dùng 2 executor × 2 core × 1 GB, `spark.sql.shuffle.partitions=6`. Mặc định 200 phần là quá nhiều cho dữ liệu một tháng.
- Số executor không phải số worker: một worker chạy được nhiều executor nếu đủ core và RAM. Ở đây RAM mới là thứ thiếu, không phải CPU.
- Nhiều tháng chạy chung một Spark session nhanh hơn nhiều so với mỗi tháng một lệnh, nhưng khoảng 20 tháng nên mở session mới, vì RAM tăng dần.

## 8. Phân công

| | Người 1: Ingestion + Storage | Người 2: Metadata + Xử lý | Người 3: API + Consumption |
|---|---|---|---|
| Phụ trách | HDFS, cụm Spark, Kafka, bronze, Airflow | Delta, Metastore, silver | Trino, Superset, gold |
| Dữ liệu | Batch dữ liệu cũ và bảng danh mục, `simulator`, streaming ra bronze | `sales`, `transactions`, `store_calendar`, `quarantine`, sinh bảng nhân viên | Khách và lượng bán theo ngày, khuyến mãi |
| Bài toán | Bảng đặc trưng (`visit_features`), model dự báo | Tính số người cần, xếp ca | Dashboard, hiệu quả khuyến mãi |
| Số đo | 1, 2, 3 executor | CSV so với Delta, `OPTIMIZE` | Trino so với Spark SQL |
| Demo | Tắt 1 slave, dữ liệu vẫn đọc được. Tắt job streaming trong lúc cửa hàng vẫn gửi, bật lại không mất dữ liệu | Xóa nhầm, đọc lại bản cũ | Spark ghi, Trino đọc ngay |
| Báo cáo | Lưu trữ, nạp dữ liệu, dự báo | Delta, xử lý, xếp ca | Truy vấn, dashboard |

Người 1 nạp trước 1 tháng vào bronze để hai người kia có dữ liệu viết code. Trong lúc chờ model, Người 2 viết phần xếp ca với số tạm "giống tuần trước".

Cả ba đều phải chạy và giải thích được toàn bộ luồng.

## 9. Trạng thái

- [x] Dựng và nối 8 container trên một máy
- [x] Tải Favorita, kiểm tra chất lượng dữ liệu
- [x] Chốt bài toán và luồng dữ liệu
- [ ] Chốt tên bảng, tên cột của bronze, silver, gold
- [x] Mount `raw-data/`, chỉnh cấu hình Kafka
- [x] Batch: `stores`, `items`, `holidays_events`, `oil`, `transactions`
- [x] Batch: `sales` đến 31/07/2016, đo thời gian và dung lượng
- [x] Tạo hai topic Kafka
- [x] Viết `simulator`, job streaming ghi bronze
- [x] Gửi 01/08/2016–31/07/2017 qua Kafka
- [ ] Sinh bảng nhân viên, bảng `hour_share`
- [x] Silver: đủ 55 tháng, `sales` 123.926.072 dòng khớp bronze (còn `employees`)
- [x] Gold: `visits_daily`, `sales_daily`, `promo_effect` đủ 55 tháng, khớp silver
- [x] Dự báo số khách: WAPE 4,00%, cách "giống tuần trước" là 5,59%
- [ ] Dự báo lượng bán theo `family`
- [ ] Tính số người cần, xếp ca
- [ ] Dashboard
- [ ] Gửi chậm 01–15/08/2017 lúc demo
- [ ] Airflow: chạy tự động silver → gold → dự báo → xếp ca
- [ ] Số đo kiến trúc, ba phần demo
- [ ] Báo cáo `.docx`

Image Spark đã có `numpy` (`pyspark.ml` cần), chưa có `pandas`.

## 10. Quy ước

- Mọi job viết bằng PySpark, không dùng Scala. Riêng `simulator` là Python thường, vì nó đóng vai hệ thống bên ngoài. Ưu tiên hàm có sẵn của DataFrame, hạn chế Python UDF vì chậm.
- Mỗi job chạy được bằng một lệnh `spark-submit`, tháng hoặc ngày truyền qua tham số. Chạy lại không sai dữ liệu. Lỗi thì dừng hẳn, không bắt lỗi rồi chỉ in ra. Nhờ vậy gắn Airflow không phải sửa job.
- Không tự đổi phiên bản công cụ. Delta 3.3.2 lỗi khi ghi đè bảng trên Spark 3.5.7. Hive Metastore 4 có báo cáo lỗi với Spark 3.5.
- Tên Docker network không có dấu `_`.
- Job nặng chạy theo từng tháng, lỗi tháng nào chạy lại tháng đó. Docker trên máy đã kiểm tra chỉ có 7,4 GB RAM, mặc định bằng nửa RAM máy. Muốn tăng thì đặt `memory` trong `.wslconfig`.
- `simulator` gửi lại một đoạn sẽ tạo dòng trùng ở bronze. Silver phải bỏ trùng được, không sửa bronze.
- Dự báo phải chia train/test theo thời gian, và so với cách đoán "giống cùng thứ tuần trước".
- Dữ liệu giả lập dùng seed cố định để ba máy ra kết quả giống nhau.
