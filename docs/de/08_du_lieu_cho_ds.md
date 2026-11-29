# 08 · Chuẩn bị dữ liệu cho DS (silver → `ds_data`)

**Đầu vào:**
- Checklist G3 đã đạt ([03 §9](03_silver_cdc_scd_dq.md)): `silver.baskets` có đủ `prior` và `holdout`, stream đã phát xong.
- Schema `ds_data` và volume `ds_data.exports` đã có ([devops/05 bước 4](../devops/05_databricks_platform.md)).

**Đầu ra (schema `ds_data`, DE sở hữu, DS chỉ đọc):**

| Bảng / file | Nội dung | Ai dùng |
|---|---|---|
| `ds_data.data_versions` | Mỗi phiên bản dữ liệu một dòng: thời điểm tạo, số giỏ `prior` / `holdout` | Đối soát |
| `ds_data.baskets` | **Bản cố định** của `silver.baskets` theo `data_version` | Nguồn của mọi bảng dưới |
| `ds_data.ds_prepare_products` | Danh mục cố định theo phiên bản | Nội bộ DE, DS không dùng |
| `ds_data.ds_prepare_holdout` | Thứ tự món stream cố định theo phiên bản | Nội bộ DE, DS không dùng |
| `ds_data.item_index` | Mã hóa item thành `idx` (0 = phổ biến nhất) cho 3 cấp `product` / `aisle` / `department` | DS, view `gold.*` |
| `ds_data.transactions` | Giỏ hàng theo 3 cấp, `items array<int>` tăng dần, `scale_bucket` 0–99 | DApriori, DATID, FP-Growth |
| `ds_data.holdout_eval` | Đơn holdout chia thành `context` / `targets`, chia `val` / `test` | Đánh giá gợi ý (E7) |
| `/Volumes/instacart/ds_data/exports/<v>/<grain>/scale=<pct>/part-*.txt` + `<v>/_manifest.json` | File txt, mỗi dòng một giao dịch | Hadoop MapReduce / Spark ở máy local ([ds/03](../ds/03_hadoop_mapreduce_local.md)) |

**Xong khi:** checklist mục 7 đạt, và DS xác nhận đọc được (mốc G3 của DS, [ds/00 §5](../ds/00_tong_quan_ds.md)).

---

## 1. Vì sao DE làm phần này

- **Một nguồn dữ liệu cho mọi thực nghiệm.** Databricks và cụm Hadoop local đều đọc từ cùng `ds_data.transactions` (local đọc qua file txt xuất ra). Số cặp phổ biến của MapReduce vì vậy so được với số của DApriori.
- **Dữ liệu cố định.** `silver.baskets` là materialized view và có thể được tính lại khi pipeline chạy. Thực nghiệm kéo dài nhiều tuần thì cần một bản **không đổi**.
  - Không dùng `VERSION AS OF` trên MV, vì time travel trên bảng do pipeline quản lý không chắc được hỗ trợ.
  - Không dùng `CLONE`, vì clone không áp dụng cho MV / streaming table.
  - Dùng **`INSERT … SELECT` có chặn ghi lần hai**.
- **Quyền rõ ràng.** DS có `SELECT` trên `ds_data` và không sửa được dữ liệu đầu vào của chính mình.

## 2. Snapshot theo `data_version`

[`01_snapshot.sql`](../../src/tasks/ds_prepare/01_snapshot.sql) cố định ba đầu vào:

| Bảng | Dữ liệu theo phiên bản |
|---|---|
| `ds_data.baskets` | Giỏ prior/holdout từ `silver.baskets`, giữ tập `product_id` tăng dần |
| `ds_data.ds_prepare_products` | Khóa, tên, aisle và department từ `silver.dim_product` |
| `ds_data.ds_prepare_holdout` | Danh sách `product_id` theo `add_to_cart_order` của stream cho từng giỏ holdout |

`order_id`, `user_id`, `product_id` và khóa danh mục phải nằm trong miền INT dương. Script dừng khi
phát hiện giỏ trùng, sản phẩm không có trong danh mục, hoặc thứ tự món stream thiếu, trùng hay lệch tập
sản phẩm của giỏ. Khi cả ba phần đã ghi và kiểm đủ prior/holdout, script ghi `data_versions` với số giỏ,
nguồn và thời điểm tạo. Metadata này xác nhận snapshot sẵn sàng cho bước mã hóa.

Mỗi phần chỉ insert khi chưa có dữ liệu của phiên bản đó. Nếu lỗi giữa các phần, repair dùng cùng
catalog, schema và nguồn được giữ ổn định từ lần đầu. Delta commit theo từng bảng, nên cần giữ nguồn
silver đứng yên đến khi snapshot hoàn tất và chỉ chạy một writer vào schema DS. Các phần đã ghi được
sử dụng lại. Nếu cần thay dữ liệu đầu vào đã cố định, dùng một phiên bản mới và lưu lại nguyên nhân.

**Quy tắc phiên bản**

- Tạo `v1` sau G3 và giữ dữ liệu đó cố định. Các lần chạy lại cùng phiên bản chỉ tái tạo dữ liệu dẫn xuất từ snapshot đã chốt.
- Khi cần dữ liệu khác, tạo `v2` và ghi lý do để DS chạy lại thí nghiệm. Giữ `v1` để so sánh.
- Nếu thực sự phải tạo lại `v1`, thông báo DS để loại bỏ kết quả cũ, tạm dừng mọi writer và
  xóa riêng phiên bản đó (`DELETE … WHERE data_version = 'v1'`) ở đủ bảy bảng
  `data_versions`, `baskets`, `ds_prepare_products`, `ds_prepare_holdout`, `item_index`,
  `transactions` và `holdout_eval`. Chỉ chạy lại sau khi đối soát cả bảy bảng đã sạch `v1`.
  Nếu đã có file xuất, thu hồi manifest cũ trước khi công bố lại.

## 3. Mã hóa item và giao dịch theo 3 cấp

[`02_index_transactions.sql`](../../src/tasks/ds_prepare/02_index_transactions.sql) dùng dữ liệu snapshot:

- `item_index` có ba cấp `product`, `aisle`, `department`. `freq_prior` đếm **số giỏ prior chứa item**.
  `idx` đánh liên tục từ 0 theo tần suất giảm dần và khóa số tăng dần khi hòa. DS lọc top-N bằng `idx < N`.
  Thứ tự support này giúp DATID bỏ qua bước sắp xếp ([ds/02 §3](../ds/02_thuat_toan_spark.md)).
- `transactions.items` là tập `idx` tăng dần. Một đơn mua nhiều sản phẩm cùng aisle hoặc department
  vẫn có một `idx` của nhóm đó. Holdout chỉ giữ item đã có trong prior theo từng cấp. Nếu một giỏ không
  còn item ở một cấp, giỏ đó không tạo giao dịch ở cấp đó. Ghi số món holdout bị bỏ do
  không có trong prior trong checklist §7.
- `scale_bucket = pmod(xxhash64(order_id), 100)`, với `order_id` kiểu INT. Các ngưỡng 10, 25, 50, 100
  tạo tập con lồng nhau và tất định ([ds/01 §1](../ds/01_du_lieu_thuc_nghiem.md)).
- `REPLACE WHERE data_version = :v` tính lại riêng index và transactions của phiên bản đó. Danh mục
  đã cố định, nên thay đổi tên hoặc phân loại ở silver không đổi mã hay giao dịch của `v1`.

## 4. Tập đánh giá `ds_data.holdout_eval`

[`03_holdout.sql`](../../src/tasks/ds_prepare/03_holdout.sql) mã hóa danh sách holdout đã cố định ở bước 01.
Lọc sản phẩm chưa có trong prior rồi chọn đơn còn ít nhất hai item. `context` là nửa đầu làm tròn lên,
`targets` là phần còn lại **theo thứ tự bỏ vào giỏ**. Sau khi chia, cả hai mảng được sắp tăng dần theo
`idx` để DS so tập bằng phép `=`. Hash `xxhash64(order_id, 'eval')` chia đơn vào `val` hoặc `test`.
Bảng chỉ insert lần đầu cho mỗi phiên bản. Nếu kết quả bằng 0 dòng, replay cũng cho cùng kết quả vì
đầu vào đã cố định.

## 5. Xuất file cho Hadoop local

[`export_txt.py`](../../src/tasks/ds_prepare/export_txt.py) lấy `transactions` của
phiên bản đã chọn và chỉ xuất split `prior`. Mỗi dòng chứa các `idx` cách nhau
bằng dấu cách. Giữ nguyên `scale_bucket` để ba cấp có cùng tập đơn ở mỗi quy mô.

Job ghi 12 thư mục `/Volumes/<catalog>/<ds_schema>/exports/<v>/<grain>/scale=<pct>/`
với ba cấp và bốn quy mô 10/25/50/100. Sau mỗi lần ghi, Spark đọc lại và so số dòng
với số giao dịch nguồn. Job thu hồi manifest trước khi ghi đè và công bố
`<v>/_manifest.json` sau khi cả 12 thư mục đạt. DS chỉ tải file khi job `check`
đã đạt và manifest có đủ 12 số đếm.

Volume prod `instacart.ds_data.exports` trỏ vào `ds-data/exports` cho AzCopy.
Dev dùng volume `exports` trong schema dev riêng. Xem cách đưa file vào HDFS
ở [DS/03 §3](../ds/03_hadoop_mapreduce_local.md).

## 6. Job `ds-prepare`

[`jobs_ds_prepare.yml`](../../bundles/resources/jobs_ds_prepare.yml) khai báo `ds_prepare` với
`max_concurrent_runs: 1`, không có lịch. Ba task dùng chung cluster single-node.
Chạy khi quota 4 vCPU rảnh và nguồn Silver đã đạt G3.

| Task | Việc thực hiện |
|---|---|
| `prepare_tables` | Chạy 01 → 02 → 03 qua [`run_sql.py`](../../src/tasks/ds_prepare/run_sql.py) để cố định snapshot và tạo bảng dẫn xuất |
| `export_txt` | Xuất và kiểm 12 nhóm file rồi ghi manifest |
| `check` | Chạy [`04_check.sql`](../../src/tasks/ds_prepare/04_check.sql) để chặn bàn giao nếu dữ liệu sai |

Tạo schema DS dev và volume managed `exports` trong schema đó trước khi chạy.
Trong `bundles/`, deploy target `dev` rồi chạy với Silver đã nghiệm thu và
schema đích dev. Ví dụ:

```bash
databricks bundle run -t dev --params data_version=v1,silver_schema=<silver_dev>,ds_schema=<ds_dev> ds_prepare
```

Giữ nguyên `catalog`, `silver_schema`, `ds_schema` và `data_version` khi repair
hoặc chạy lại. Runner kiểm và quote tên bảng, phiên bản trước khi chạy SQL trên DBR 15.4. Prod dùng mặc định
`silver` và `ds_data`, chạy tay sau khi G3 của prod đạt.

## 7. Checklist (mốc G3 của DS)

[`04_check.sql`](../../src/tasks/ds_prepare/04_check.sql) kiểm số giỏ prior/holdout
của phiên bản khớp nguồn và snapshot, prior đủ ba cấp với khóa duy nhất, tổng món
cấp product khớp snapshot, index có 21 department và 134 aisle, và holdout chia
`val`/`test` lệch dưới 5%.

**Ghi vào báo cáo** (chạy tay, không chặn):

| Số liệu | Truy vấn | Kết quả v1 prod |
|---|---|---:|
| Số giỏ `prior` / `holdout` | `ds_data.data_versions` | 3.214.874 / 131.209 |
| Số item product / aisle / department | `ds_data.item_index` theo `grain` | 49.677 / 134 / 21 |
| Số đơn holdout dùng được để đánh giá | `ds_data.holdout_eval` theo `eval_part` | 124.364 (62.232 val / 62.132 test) |
| Số món holdout bị bỏ vì không có trong prior | Món từ `ds_prepare_holdout` đối chiếu `item_index` cấp product | 9 |
| Số dòng file xuất | `_manifest.json` | Đủ 12 số đếm, xem bảng nghiệm thu prod bên dưới |

- [x] Task `check` xanh trên prod.
- [x] `_manifest.json` prod có đủ 3 cấp × 4 quy mô.
- [x] P4 dùng vai `ds` trên sandbox đọc được `ds_data.*` và volume `exports`. `INSERT` trả `PERMISSION_DENIED`.
- [x] Báo DS (P4) rằng `v1` đã sẵn sàng và ghi ngày tạo vào [ds/00 §5](../ds/00_tong_quan_ds.md).
- [x] Chạy lại job với `v1` trên prod giữ nguyên dữ liệu và manifest.

### Nghiệm thu v1 trên dev

Ngày 26/11/2026, tạo `v1` trong `instacart.23521394_ad21_ds_data` từ `instacart.23521394_ad17_replay_silver`
đã đạt G3 ở [AD-DE-17](06c_nghiem_thu_reconciliation.md#nghiệm-thu-sau-replay-ad-st-07).
Cả ba task đều thành công ở hai lượt. [Lượt đầu](https://adb-7405615740735217.17.azuredatabricks.net/jobs/977787802741923/runs/447868960559557?o=7405615740735217) ·
[Lượt chạy lại](https://adb-7405615740735217.17.azuredatabricks.net/jobs/977787802741923/runs/971019481850633?o=7405615740735217)

| Số liệu | Kết quả dev |
|---|---:|
| Giỏ prior / holdout trong snapshot | 3.214.874 / 131.209 |
| Item cấp product / aisle / department | 49.677 / 134 / 21 |
| Holdout dùng được theo val / test | 62.232 / 62.132 |
| Dòng món holdout có sản phẩm chưa có trong prior | 9 |

Manifest tại `/Volumes/instacart/23521394_ad21_ds_data/exports/v1/_manifest.json` có đủ 12 số đếm:

| Cấp | 10% | 25% | 50% | 100% |
|---|---:|---:|---:|---:|
| product | 321.030 | 803.462 | 1.606.589 | 3.214.874 |
| aisle | 321.030 | 803.462 | 1.606.589 | 3.214.874 |
| department | 321.030 | 803.462 | 1.606.589 | 3.214.874 |

Hai lượt kiểm `01f1e99a-339c-1383-b5f7-1ebfd72adcc4` và `01f1e99c-de1e-1e82-86d5-fbb3d21bac8c` cho cùng số dòng và cùng tổng
`xxhash64` trên từng hàng nghiệp vụ của cả bảy bảng. Hai bản manifest trùng nội dung.
Đã kiểm quyền hiệu lực của Trung trên schema dev và volume để bàn giao cho AD-DS-11.
Bài thử bằng chính tài khoản DS đọc bảng, đọc file và bị từ chối `INSERT` được theo dõi
ở [issue #57](https://github.com/Vinh5905/ETL_Azure_Databricks/issues/57).

### Nghiệm thu v1 trên prod Sub D

Ngày 29/11/2026, [run 605679962192382](https://adb-7405613205911722.2.azuredatabricks.net/jobs/900607762119713/runs/605679962192382)
tạo `v1` trong `instacart.ds_data` từ `instacart.silver` sau khi
[G3 prod đạt 25/25](https://github.com/Vinh5905/ETL_Azure_Databricks/issues/55#issuecomment-7242198676).
Ba task `prepare_tables`, `export_txt` và `check` đều `SUCCESS`.
Số giỏ prior/holdout khớp dev (statement `01f1eba1-104f-1bcd-a598-e61ad4f3c76e`).
Số item theo cấp và số đơn đánh giá ở bảng trên lấy từ statement
`01f1eba1-3c3f-15cd-9100-b4407b018665`.

Manifest ở `/Volumes/instacart/ds_data/exports/v1/_manifest.json` có đủ 12 số đếm.
Quy mô 100% của cả ba cấp khớp số giỏ prior.

| Cấp | 10% | 25% | 50% | 100% |
|---|---:|---:|---:|---:|
| product | 321.030 | 803.462 | 1.606.589 | 3.214.874 |
| aisle | 321.030 | 803.462 | 1.606.589 | 3.214.874 |
| department | 321.030 | 803.462 | 1.606.589 | 3.214.874 |

#### Đối chiếu khi chạy lại v1 trên prod

Ngày 29/11/2026, [run 179477291659723](https://adb-7405613205911722.2.azuredatabricks.net/jobs/900607762119713/runs/179477291659723)
chạy với cùng tham số `v1 / instacart / silver / ds_data` và cả ba task đều `SUCCESS`.

- Hai bản manifest trùng từng byte, đủ 12 số đếm như bảng trên. SHA-256 của cả hai là
  `63443ad7a90744057b0153763b2c87fb401db00d7c497f64a45927b9739d81d7`.
- Cả bảy bảng giữ nguyên số dòng và tổng `xxhash64`. SHA-256 của bảng tổng hợp sắp theo tên bảng
  là `46a59f1a9233f1af27d9006ed106c8b778bd04f8229679e58b5563661d8fb8d0`
  ở cả hai lượt (statements `01f1eba1-38b7-13f0-a17d-885f0e975204` và
  `01f1ebbc-19c3-1a0a-b31c-537b7756f6ab`).
- `data_versions` vẫn có đúng một dòng `v1` với 3.214.874 giỏ prior, 131.209 giỏ holdout
  và cùng `created_at` (statement lượt 2 `01f1ebbc-1390-15fd-a097-ec9951b0a816`).

Từ sandbox, Trung đọc được [10.038.249 dòng trong `transactions`](https://github.com/Vinh5905/ETL_Azure_Databricks/issues/31#issuecomment-7251089914)
và [thấy manifest cùng ba thư mục xuất](https://github.com/Vinh5905/ETL_Azure_Databricks/issues/32#issuecomment-7251089981).
Câu `INSERT` vào `transactions` bị [`PERMISSION_DENIED`](https://github.com/Vinh5905/ETL_Azure_Databricks/issues/57#issuecomment-7251089915)
vì thiếu `MODIFY` (statement `01f1ebb3-0911-1773-b0f2-da99325c2784`).
[Báo cáo nghiệm thu #57](https://github.com/Vinh5905/ETL_Azure_Databricks/issues/57#issuecomment-7251739749).

## 8. Lỗi giữa chừng thì chạy lại thế nào

| Tình huống | Cách chạy lại | Vì sao không trùng / không mất |
|---|---|---|
| `prepare_tables` lỗi trong hoặc giữa 01 → 03 | Repair run cùng phiên bản, catalog và schema ban đầu | Bước 01 giữ phần snapshot đã commit, bước 02 chỉ thay phần của phiên bản đang chạy, bước 03 giữ tập đánh giá đã tạo |
| `export_txt` lỗi ở một quy mô | Repair run | Ghi đè đường dẫn tất định; công bố manifest sau khi kiểm đủ 12 nhóm file |
| `check` báo lệch | Điều tra theo thông báo; nếu silver sai thì sửa silver rồi tạo **`v2`** | `v1` không bị sửa ngầm; DS biết rõ đang dùng phiên bản nào |
| Lỡ chạy job với `data_version` đã có | Không cần làm gì | Snapshot và holdout bị chặn ghi; index/transactions tính lại ra y hệt |
| File trên volume bị xóa nhầm | Chạy lại riêng task `export_txt` | Tạo lại từ `ds_data.transactions` |
