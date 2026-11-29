# AD-DS-11 · EDA dữ liệu v1

Chạy EDA chỉ đọc trên snapshot chính thức `instacart.ds_data` (`data_version = 'v1'`) ngày 2026-11-29, từ workspace sandbox bằng warehouse `wh-ds-sandbox`. Notebook `notebooks/ds/01_eda.py` mặc định đọc đúng schema này; các truy vấn 3.1–3.4 được chạy trực tiếp để lưu kết quả và statement ID vào bằng chứng.

Statement ID: kích thước giỏ `01f1ebb3-afaf-17a2-bc0f-94914c66bbb9`; lưới n(L1)/n(C2) `01f1ebb3-b893-1328-af92-43e8dc261024`; holdout `01f1ebb3-bec1-1ac6-94c7-2ac4e00b32c1`; tần suất item để vẽ biểu đồ `01f1ebb3-de59-19ee-b568-aeaca458d7ff`.

Kiểm quyền vai DS: đọc bảng transactions và đọc volume thành công; `INSERT ... LIMIT 0` bị từ chối `PERMISSION_DENIED` (thiếu `MODIFY`). Kết quả cùng statement ID đã đăng ở #31, #32 và #57.

## Kích thước và độ dài giao dịch

| Grain | n_tx prior | avg_len | p50 | p95 | max_len |
|---|---:|---:|---:|---:|---:|
| aisle | 3,214,874 | 7.26 | 6 | 16 | 57 |
| department | 3,214,874 | 4.74 | 4 | 9 | 18 |
| product | 3,214,874 | 10.09 | 8 | 25 | 145 |

## n(L1), n(C2) theo grain và MinSupport

Ước lượng broadcast dùng 128 byte cho mỗi ứng viên C2; đây là ước lượng tải bộ nhớ, không phải phép đo RSS.

| Grain | MinSupport | n(L1) | n(C2) | Ước lượng broadcast (MiB) |
|---|---:|---:|---:|---:|
| aisle | 0.0005 | 134 | 8,911 | 1.1 |
| aisle | 0.0010 | 134 | 8,911 | 1.1 |
| aisle | 0.0020 | 132 | 8,646 | 1.1 |
| aisle | 0.0050 | 119 | 7,021 | 0.9 |
| aisle | 0.0100 | 96 | 4,560 | 0.6 |
| aisle | 0.0200 | 77 | 2,926 | 0.4 |
| aisle | 0.0500 | 49 | 1,176 | 0.1 |
| aisle | 0.1000 | 16 | 120 | 0.0 |
| aisle | 0.2000 | 6 | 15 | 0.0 |
| department | 0.0005 | 21 | 210 | 0.0 |
| department | 0.0010 | 21 | 210 | 0.0 |
| department | 0.0020 | 21 | 210 | 0.0 |
| department | 0.0050 | 21 | 210 | 0.0 |
| department | 0.0100 | 21 | 210 | 0.0 |
| department | 0.0200 | 17 | 136 | 0.0 |
| department | 0.0500 | 16 | 120 | 0.0 |
| department | 0.1000 | 13 | 78 | 0.0 |
| department | 0.2000 | 9 | 36 | 0.0 |
| product | 0.0005 | 3,402 | 5,785,101 | 706.2 |
| product | 0.0010 | 1,772 | 1,569,106 | 191.5 |
| product | 0.0020 | 837 | 349,866 | 42.7 |
| product | 0.0050 | 252 | 31,626 | 3.9 |
| product | 0.0100 | 102 | 5,151 | 0.6 |
| product | 0.0200 | 39 | 741 | 0.1 |
| product | 0.0500 | 6 | 15 | 0.0 |
| product | 0.1000 | 2 | 1 | 0.0 |
| product | 0.2000 | 0 | 0 | 0.0 |

## Ngưỡng product được chọn

Chọn MinSupport **0.001**: đây là ngưỡng nhỏ nhất trong lưới có n(L1) ≤ 2.000. Kết quả n(L1) = 1,772, n(C2) = 1,569,106, ước lượng broadcast = 191.5 MiB. Ngưỡng 0.0005 vượt mục tiêu với n(L1) = 3,402. Không có mức product đang dùng trong `experiments.yml` vượt 3.000 item phổ biến; các cấu hình aisle và department giữ nguyên theo lưới đã định nghĩa.

## Holdout

| Eval part | n_eval | avg_context | avg_targets |
|---|---:|---:|---:|
| test | 62,132 | 5.79 | 5.30 |
| val | 62,232 | 5.78 | 5.29 |

## Phân phối tần suất item

![Phân phối tần suất item theo grain từ item_index v1 prod, trục hạng và số giao dịch đều ở thang log](ad-ds-11-eda-v1-loglog.png)
