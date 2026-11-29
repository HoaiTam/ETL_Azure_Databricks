# Đổi thế hệ Event Hubs trên Sub D (AD-ST-08)

Mốc này thay kết quả ngày 26/11 vì catalog của workspace cũ đã bị xóa khi
chuyển hạ tầng. Lượt kiểm tra dùng pipeline dev riêng trên Sub D, prefix
`p3_st08_1128_`, ở chế độ triggered. [Nhận xét trên PR #239](https://github.com/Vinh5905/ETL_Azure_Databricks/pull/239#issuecomment-7234020353)

## Mốc trước khi đổi

- [Bật namespace đầu trên Sub B](https://github.com/Vinh5905/ETL_Azure_Databricks/actions/runs/46141718080) và deploy riêng pipeline stream với `eh_generation=g20261128_st08a`.
- Simulator phát 50 đơn đầu của tập train với `st08-subd-20261128-base`.
  Broker xác nhận **50/50** lúc **18:54:09 ngày 28/11** (11:54:09 UTC).
- Lượt đầu thiếu schema dev Ops để tạo event log. Sau khi tạo schema theo
  [runbook](../../06_van_hanh_chay_lai.md#62-đổi-thế-hệ-event-hubs-ad-st-08),
  chạy lại update thường `24a60797-41eb-4752-932a-db7def50e88d` trên cùng
  namespace và lô đã gửi. Update `COMPLETED` lúc 19:18:32 (12:18:32 UTC).

Pipeline dev `eb1105a1-2bd5-422e-ac4d-a0007629af43` dùng các bảng
`instacart.p3_st08_1128_bronze.order_events` và
`instacart.p3_st08_1128_silver.stream_orders`. Truy vấn đối soát lúc
19:18:42 (12:18:42 UTC) dùng `new_generation=g20261128_st08b` và
`replay_run_id=st08-subd-20261128-replay` để chuẩn bị so sánh hai mốc.
[Truy vấn đối soát](../../stream_generation_reconciliation.sql)

| Chỉ số | Mốc trước |
|---|---:|
| `bronze_rows` | 50 |
| `previous_bronze_rows` | 50 |
| `previous_bronze_checksum` | `-92589178091316604324` |
| `new_generation_rows` | 0 |
| `new_replay_rows` | 0 |
| `new_kafka_keys` | 0 |
| `new_min_offset` | `NULL` |
| `silver_rows` | 50 |
| `silver_order_keys` | 50 |
| `silver_replayed_orders` | 0 |

## Tạo lại namespace và phát lại lô 50 đơn

- [Tắt namespace ban đầu](https://github.com/Vinh5905/ETL_Azure_Databricks/actions/runs/46144107867)
  rồi [tạo namespace mới](https://github.com/Vinh5905/ETL_Azure_Databricks/actions/runs/46144324260).
  Xác nhận namespace cũ đã biến mất trước lượt bật và namespace mới có tên khác.
- Deploy `eh_generation=g20261128_st08b` trên cùng pipeline dev và giữ nguyên
  hai bảng đích. Phát lại đúng 50 đơn đầu với `st08-subd-20261128-replay`.
  Broker xác nhận **50/50** lúc **19:25:37 ngày 28/11** (12:25:37 UTC).
- Update thường `715d3a99-a1ac-468a-b39a-f867a090c10f` dừng lúc cấp compute
  vì `AZURE_QUOTA_EXCEEDED_EXCEPTION`. Sub D đang dùng đủ quota DDSv4 East Asia
  4/4 vCPU. Crawler đã kết thúc lúc 20:14 (13:14 UTC), nhưng đến cuối lượt
  kiểm tra lúc 20:28 (13:28 UTC), Azure vẫn báo quota 4/4 vCPU.

Namespace được giữ qua đêm để nghiệm thu lịch tự tắt. Ngày 29/11, lượt
[`stream-toggle` theo lịch](https://github.com/Vinh5905/ETL_Azure_Databricks/actions/runs/46198033899)
đã xóa namespace và ba secret Event Hubs. P1 xác nhận mục cuối của
[AD-OPS-24 #26](https://github.com/Vinh5905/ETL_Azure_Databricks/issues/26#issuecomment-7249783106)
đã đạt và đóng issue. Lô replay ngày 28/11 cần được gửi lại vào namespace mới
với generation và run ID mới. Kiểm tra dry-run từ cùng hai CSV cho đúng 50
mã đơn và đúng thứ tự của lượt trước.

## Xác minh lại mốc trước ngày 29/11

Lúc 11:35:22 (04:35:22 UTC), truy vấn trên cùng hai bảng của pipeline dev
trả **50 bản tin Bronze** với checksum `-92589178091316604324` và
**50 đơn Silver duy nhất**. Các số khớp mốc ngày 28/11. Tham số dùng để tiếp
tục là `new_generation=g20261129_st08c` và
`replay_run_id=st08-subd-20261129-replay`. Tại mốc trước, các bộ đếm
của generation và lượt replay này đều bằng 0, offset nhỏ nhất là `NULL`.
Azure báo dùng 0/4 vCPU DDSv4 và 0/6 vCPU khu vực East Asia trên Sub D.

## Tiếp tục replay trên namespace mới

- Lượt [bật Event Hubs ngày 29/11](https://github.com/Vinh5905/ETL_Azure_Databricks/actions/runs/46225694184)
  hoàn tất trên Sub B. Trước khi bật, nhóm tài nguyên stream đã được xác nhận
  không còn trong các subscription mà tài khoản P3 có thể kiểm tra.
- `bundle validate --strict` đạt với bundle dev tách riêng. Deploy chỉ cập
  nhật `pipelines.instacart_stream` sang `g20261129_st08c`, giữ nguyên
  pipeline ID, các bảng đích và chế độ triggered.
- Broker xác nhận **50/50** đơn cho lượt `st08-subd-20261129-replay` lúc
  11:41:25 (04:41:25 UTC). Lô replay dùng đúng 50 mã đơn đã kiểm ở mốc trước.

## Kết quả sau replay ngày 29/11

Update `0b48a2fa-d304-4d74-ab61-6cfc67ac43bb` chạy trên cùng pipeline dev,
chọn bốn bảng Bronze/Silver và giữ `full_refresh=false`. Update
`COMPLETED` lúc **11:52:10 (04:52:10 UTC)**. Event log ghi nhận flow
`kafka_g20261129_st08c` trong update này.

Truy vấn đối soát trên `wh-instacart-bi` hoàn tất lúc **11:52:50
(04:52:50 UTC)** với cùng bảng và tham số ở mốc trước.

| Chỉ số | Trước khi phát lại | Sau update |
|---|---:|---:|
| `bronze_rows` | 50 | 100 |
| `previous_bronze_rows` | 50 | 50 |
| `previous_bronze_checksum` | `-92589178091316604324` | `-92589178091316604324` |
| `new_generation_rows` | 0 | 50 |
| `new_replay_rows` | 0 | 50 |
| `new_kafka_keys` | 0 | 50 |
| `new_min_offset` | `NULL` | 0 |
| `silver_rows` | 50 | 50 |
| `silver_order_keys` | 50 | 50 |
| `silver_replayed_orders` | 0 | 50 |

Flow mới đọc từ offset 0. Bronze giữ nguyên 50 bản tin cũ và ghi thêm đúng
50 bản tin replay. Silver cập nhật đủ 50 đơn hiện có, mỗi đơn giữ một dòng.
Ba tiêu chí của [AD-ST-08 #71](https://github.com/Vinh5905/ETL_Azure_Databricks/issues/71)
đều đạt.

## Tắt Event Hubs sau nghiệm thu

Lượt [`stream-toggle down` thủ công](https://github.com/Vinh5905/ETL_Azure_Databricks/actions/runs/46226747737)
hoàn tất ngày 29/11. Azure xác nhận nhóm tài nguyên stream đã được xóa.
Giữ pipeline dev ở chế độ triggered.
