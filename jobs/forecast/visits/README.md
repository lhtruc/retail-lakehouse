# Dự báo số khách

Dự báo **số khách mỗi ngày của từng cửa hàng trong 7 ngày tới**. "Khách" ở đây là số hóa đơn (`transactions`), không tính người vào mà không mua.

Kết quả chuyển cho phần xếp ca: số khách trong ngày → số khách từng giờ → số thu ngân cần.

## Luồng

```text
silver.transactions ───┐
silver.store_calendar ─┼→ visit_features.py → gold.visit_features → visit_forecast.py ─┬→ gold.visit_forecast
silver.stores ─────────┘                                                                └→ gold.forecast_metrics
```

| File | Việc | Trạng thái |
|---|---|---|
| `visit_features.py` | Tạo bảng đầu vào cho model, mỗi dòng là một cửa hàng, một ngày | Xong |
| `visit_forecast.py` | Học, kiểm tra, dự báo, ghi kết quả | Xong |

Dữ liệu đi từ bảng Delta này sang bảng Delta khác, không xuất ra CSV.

## Mốc thời gian

Coi như hôm nay là 31/07/2017.

| Từ ngày | Đến ngày | Làm gì | Số dòng |
|---|---|---|---|
| 08/01/2013 | 03/07/2017 | Học | 80.751 |
| 04/07/2017 | 31/07/2017 | Kiểm tra (4 tuần) | 1.512 |
| 01/08/2017 | 07/08/2017 | Dự báo, sau demo thì so với số thật | 54 cửa hàng × 7 ngày = 378 |

Bỏ 415 dòng vì 4 tuần trước đó không có số nào để tính, ví dụ tuần đầu cửa hàng mới mở.

Kiểm tra xong thì học lại trên toàn bộ dữ liệu đến 31/07/2017 rồi mới dự báo. Các mốc là tham số của job, không viết cứng.

## Nhãn và đầu vào

**Nhãn:** `visits`, số khách của ngày cần đoán.

| Nhóm | Cột | Ý nghĩa |
|---|---|---|
| Khách cùng thứ | `lag_7`, `lag_14`, `lag_21`, `lag_28` | Số khách 7, 14, 21, 28 ngày trước |
| Khách cùng thứ | `dow_mean`, `dow_median`, `dow_std`, `dow_min`, `dow_max` | Trung bình, trung vị, độ lệch, thấp nhất, cao nhất của 4 lần trên |
| Mức khách chung | `mean_28` | Trung bình 28 ngày liền, tính lùi từ 7 ngày trước |
| Lịch | `day_of_week`, `is_weekend`, `day_of_month`, `month` | |
| Lãnh lương | `is_payday`, `days_since_payday` | Khu vực công ở Ecuador trả lương ngày 15 và ngày cuối tháng, theo trang dữ liệu Favorita |
| Ngày lễ | `is_holiday`, `prev_is_holiday`, `next_is_holiday` | Hôm đó, hôm trước, hôm sau có lễ không |
| Ngày lễ | `holiday_length` | Số ngày nghỉ liền nhau, tính cả cuối tuần. Không thuộc đợt lễ nào thì bằng 0 |
| Cửa hàng | `store_nbr`, `type`, `cluster` | Dữ liệu không có diện tích, `mean_28` thể hiện độ lớn |

**Không dùng:**

- Số khách của 1–6 ngày trước: khi đoán cho ngày thứ 7 thì chưa biết.
- Giá dầu, lượng bán của ngày cần đoán: lúc dự báo chưa biết.
- Tổng số khách: chỉ là trung bình nhân số ngày.

**Ngày thiếu số khách:** để trống, không điền 0, rồi thay bằng trung bình của các tuần còn lại.

## Cách chạy

```bash
docker compose exec master spark-submit /opt/jobs/forecast/visits/visit_features.py --today 2017-07-31
docker compose exec master spark-submit /opt/jobs/forecast/visits/visit_forecast.py --today 2017-07-31
```

`--today` là ngày cuối đã có số khách, hai job phải dùng cùng một ngày. `visit_features` ghi đè cả bảng, còn `visit_forecast` chỉ thay đúng 7 ngày đang dự báo.

## Model và cách đánh giá

- Model: `GBTRegressor` của Spark ML, một model chung cho cả 54 cửa hàng.
- Model đoán tỷ lệ `visits / dow_mean` (lấy log), tức là hôm đó đông hơn hay vắng hơn mức thường ngày bao nhiêu, rồi nhân lại ra số khách. Nhờ vậy cửa hàng lớn và nhỏ học chung được.
- Mốc so sánh: đoán "giống cùng thứ tuần trước" (`lag_7`) và "trung bình cùng thứ 4 tuần" (`dow_mean`).
- Chia học và kiểm tra theo thời gian, không chia ngẫu nhiên.
- Cách làm được chọn trên 06/06–03/07/2017, tức là trước 4 tuần kiểm tra, để điểm kiểm tra không bị thiên vị.

Thử trên 06/06–03/07/2017 (WAPE, càng thấp càng tốt):

| Model đoán | Học từ 2013 | Học 1 năm gần nhất |
|---|---|---|
| Thẳng số khách | 5,38% | 5,67% |
| Log số khách | 5,24% | 5,30% |
| Log tỷ lệ so với `dow_mean` | **4,34%** | 4,31% |

Hai khoảng học gần như bằng nhau nên dùng toàn bộ dữ liệu, đỡ thêm một tham số.

Kết quả trên 4 tuần kiểm tra, 04–31/07/2017:

| Cách đoán | Lệch trung bình (khách) | RMSE | WAPE |
|---|---|---|---|
| Giống tuần trước | 91,69 | 135,21 | 5,59% |
| Trung bình 4 tuần | 72,79 | 105,78 | 4,44% |
| **Model GBT** | **65,53** | **95,93** | **4,00%** |

## Bảng kết quả

- `gold.visit_forecast`: `store_nbr`, `date`, `predicted_visits`. Phần xếp ca đọc đúng ba cột này. Giữ lại dự báo cũ để so với số thật sau demo.
- `gold.forecast_metrics`: sai số của model và của mốc so sánh.

## Tham khảo

- [Lời giải hạng 8 Recruit Restaurant Visitor Forecasting](https://github.com/maxhalford/kaggle-recruit-restaurant): dự báo số khách mỗi nhà hàng mỗi ngày.
- [Tổng hợp các cuộc thi dự báo trên Kaggle](https://arxiv.org/pdf/2009.07701): cách làm của các đội giải nhất Rossmann, Favorita, Recruit.
- [Trang dữ liệu Favorita](https://www.kaggle.com/c/favorita-grocery-sales-forecasting/data)
