# Gold — API + Consumption

Các job dùng Spark 3.5.7, Delta 3.3.3 và Hive Metastore đã có trong Docker.
Không nạp lại CSV trực tiếp trong job Gold. Mỗi job nhận bắt buộc `--month YYYY-MM`,
ghi vào schema `gold`, phân vùng theo `month`, và chỉ thay thế tháng yêu cầu
bằng giao dịch Delta `replaceWhere` khi chạy lại. Tháng không có dữ liệu sẽ báo lỗi,
không ghi đè bảng. Chạy tuần tự các job, không cập nhật cùng bảng/tháng đồng thời.

## Schema và nguồn

| Bảng | Khóa trong tháng | Nguồn |
|---|---|---|
| gold.visits_daily | date, store_nbr | silver.transactions, silver.stores, silver.store_calendar, silver.sales nếu đã có |
| gold.sales_daily | date, store_nbr, family | silver.sales, silver.items, silver.stores |
| gold.promo_effect | store_nbr, item_nbr | silver.sales, silver.items, silver.stores |

- `visits_daily.visits` là số hóa đơn, không phải số người thực tế. Giữ `is_anomaly`
  từ Silver; nếu có sales nhưng thiếu transactions thì `visits=NULL`, `is_missing=true`.
  Không tạo hàng cho ngày không có bằng chứng giao dịch hoặc bán hàng; không lấy
  lịch tương lai làm dữ liệu lịch sử. Nếu chưa có sales của tháng, chạy lại visits
  sau khi Silver sales được nạp để bổ sung các trường hợp thiếu.
- `sales_daily.gross_units` là tổng số dương, `returned_units` là trị tuyệt đối
  số âm, `net_units` là số bán ròng. Giữ số thập phân. `active_items` là số mặt hàng
  khác nhau có số bán dương trong nhóm; không cộng chỉ số distinct này qua các ngày.
- `promo_effect` so sánh cùng cửa hàng, mặt hàng và tháng; `date` là ngày đầu tháng.
  Tách true/false/unknown, giữ số quan sát và tổng lượng bán từng nhóm, loại hàng
  trả khỏi so sánh và đếm riêng `return_rows`. Không suy ra zero từ dòng không tồn tại.
  `promo_uplift_pct` chỉ có giá trị khi đủ cả hai nhóm và trung bình không KM > 0.
  Đây là chênh lệch quan sát, không phải tác động nhân quả. Khi tổng hợp, dùng
  AVG(promo_uplift_pct) trên các cặp đủ điều kiện (trọng số mỗi cặp bằng nhau);
  kèm count các cặp và số quan sát. Không tính tỷ lệ doanh thu do không có giá.
- Ba bảng có `city`, `state`, `store_type`, `cluster` để lọc dashboard.
  `month` luôn là STRING YYYY-MM.

## Thử một tháng

Sau khi đã nạp Bronze và chạy Silver (stores, items, store_calendar, transactions,
sales của tháng), tại PowerShell trong thư mục repo:

```powershell
docker compose exec master spark-submit /opt/jobs/gold/visits_daily.py --month 2016-07
docker compose exec master spark-submit /opt/jobs/gold/sales_daily.py --month 2016-07
docker compose exec master spark-submit /opt/jobs/gold/promo_effect.py --month 2016-07
docker compose exec trino trino --execute "SHOW TABLES FROM delta.gold"
```

Có thể chạy visits trước khi có sales. Hai job còn lại yêu cầu Silver sales.
Đổi tháng theo dữ liệu nhóm đã nạp; tháng 2016-07 là ví dụ trước mốc Kafka, có
dữ liệu khuyến mãi. Không chạy job cho dữ liệu chưa nạp.

## Truy vấn Superset / Trino

```sql
SELECT date, store_nbr, SUM(visits) AS receipts, SUM(CASE WHEN is_missing THEN 1 ELSE 0 END) AS missing_store_days
FROM delta.gold.visits_daily GROUP BY date, store_nbr;

SELECT date, family, SUM(gross_units) AS units_sold,
       SUM(returned_units) AS units_returned, SUM(net_units) AS net_units
FROM delta.gold.sales_daily GROUP BY date, family;

SELECT month, family, AVG(promo_uplift_pct) AS avg_pair_uplift_pct,
       COUNT(promo_uplift_pct) AS comparable_pairs,
       SUM(promo_observations) AS promo_observations,
       SUM(nonpromo_observations) AS nonpromo_observations,
       SUM(unknown_observations) AS unknown_observations
FROM delta.gold.promo_effect GROUP BY month, family;
```

Kết quả nhân sự: lấy `gold.staffing_need` và `gold.shift_schedule` của Người 2,
join theo cửa hàng, ngày, giờ và vai trò sau khi tổng hợp lịch ca. Giờ bắt đầu
inclusive, giờ kết thúc exclusive. Không đưa tên/số điện thoại nhân viên lên dashboard.
Kết quả dự báo: `gold.visit_forecast` và `gold.forecast_metrics` khi Người 1 hoàn thành;
hiện cũng có code `jobs/forecast/sales_family.py` tạo dự báo sales theo family.
Không sửa hoặc tạo chồng bảng của thành viên khác.

## Kiểm thử

```powershell
docker compose cp tests/test_gold.py master:/tmp/test_gold.py
docker compose exec -e GOLD_JOBS_DIR=/opt/jobs master spark-submit --master "local[2]" /tmp/test_gold.py
```

Các test dùng fixture tạo trong bộ nhớ, không ghi vào HDFS. Sau đó chạy lại Gold
cùng tháng 2 lần, kiểm tra số dòng/tổng KPI không tăng vì trùng. Thử thêm tháng
thứ hai, xác minh tháng đầu vẫn giữ nguyên. Kiểm tra các tổng lượng hóa đơn,
net_units và source_rows với bảng Silver cùng tháng. Chạy Trino sau mỗi lần Spark
commit để đối chiếu kết quả và ghi benchmark thực tế.
