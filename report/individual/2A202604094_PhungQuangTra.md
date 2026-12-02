# Báo cáo cá nhân — Lab 18

## 1. Thông tin

- Họ và tên: Phùng Quang Trà
- MSSV: 2A202604094
- Lớp: L3B
- Repo bài nộp: https://github.com/phungtr/K5-L3L4-Track2-DAY18-PhungQuangTra-2A202604094-Data-Pipelines
- Commit được nộp: f40ffd6
- Python, hệ điều hành và phiên bản dependency thực tế: Python 3.12.10, Windows 11 Home (10.0.26300), pytest 9.2.0

## 2. Tóm tắt cách làm

Pipeline mô phỏng luồng sau: DB nguồn ghi mọi thay đổi vào WAL; replication slot giữ vị trí mà connector đã đọc; sự kiện CDC và sự kiện outbox được đẩy lên Kafka, trong đó key quyết định partition; consumer ghi vào sink rồi mới commit offset. Để chứng minh sink chịu được crash, bài chạy bốn lượt đối chứng {merge, append} × {không crash, crash + replay}, rồi so số dòng, tổng COD và SHA-256 của từng lượt. Môi trường chỉ là mô phỏng: mọi thứ chạy trong bộ nhớ trên một tiến trình, không có mạng, Kafka hay Postgres thật. SQLite giả lập WAL và replication slot, nên "byte WAL" là số do chương trình tự tính. `LocalKafkaBroker` giả lập Kafka và chia partition theo MD5 của key. `LocalSchemaRegistry` chỉ kiểm hai quy tắc của BACKWARD.

## 3. Kết quả và bằng chứng

- Code: [`../../lab/src/template.py`](../../lab/src/template.py)
- Log core (M1–M5): [`../../lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt) — `10 passed`
- Log edge + FROZEN: [`../../lab/results/pytest-edge.txt`](../../lab/results/pytest-edge.txt) — `18 passed`
- `python lab/tools/check_frozen.py` → `FROZEN OK: 17/17 protected files match.`

### M1 — Delete Visibility

Lệnh: `python lab/tools/test_lab.py lab/tests/autograder -k m1 -q` (2 test đạt).

Kết quả quan sát được:

| Luồng đọc | Kết quả |
|---|---|
| Nightly batch (`extract_nightly_batch`) | 9 vận đơn: LX-1001…LX-1008, LX-HOP-001; **không có** LX-DEL-001; LX-HOP-001 chỉ còn `COD_COLLECTED` → `batch_saw_delete=False`, `batch_saw_intermediate_failed=False` |
| Log-based CDC (`read_cdc_events`) | LX-HOP-001: `CREATED → IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED`; 1 sự kiện `op="d"` (before = LX-DEL-001, after = null); 1 tombstone (`value=None`) |

Batch chỉ `SELECT` ảnh chụp hiện tại của bảng. Dòng LX-DEL-001 đã bị xóa nên không còn để đọc, còn các trạng thái `IN_TRANSIT` và `DELIVERY_FAILED` đã bị `UPDATE` ghi đè. CDC đọc WAL nên giữ được mọi thay đổi đã commit, kể cả delete, theo đúng thứ tự LSN. Điều kiện là slot phải được tạo trước khi insert (`template.py:56`).

Tombstone có `value=None` để Kafka compaction xóa hẳn key, nên phải kiểm `isinstance(value, dict)` trước khi đọc `op`, nếu không sẽ lỗi `TypeError`. Về nghiệp vụ, đối soát COD bằng batch sẽ không biết đơn nào đã bị xóa hay từng giao thất bại.

### M2 — Transactional Outbox

Lệnh: `python lab/tools/test_lab.py lab/tests/autograder -k m2 -q` (3 test đạt).

- Ghi thành công: `cod_shipments` 1 dòng, `outbox_events` 1 dòng, `aggregateid = LX-OBX-01`.
- `fail_after_order=True`: `RuntimeError` được ném ra, cả hai bảng rỗng (rollback).
- Router: topic `logix.outbox.event.Shipment`, key `LX-KEY-99`, cả 3 sự kiện cùng 1 partition, đúng thứ tự `CREATED → IN_TRANSIT → COD_COLLECTED`; headers `event_id`, `event_type`.

Dual write là ghi DB rồi mới gửi riêng lên Kafka, hai bước không chung transaction. Nếu lỗi giữa chừng thì DB có đơn mà Kafka thiếu sự kiện, hoặc ngược lại. Outbox ghi đơn hàng và `outbox_events` trong cùng một transaction (`template.py:118-122`), nên gặp lỗi thì cả hai cùng rollback, đúng như test cho thấy. Sau đó CDC đọc bảng outbox để phát sự kiện.

Router dùng `aggregateid` làm key (`template.py:150`). Cùng key thì cùng partition, và Kafka bảo đảm thứ tự trong một partition. Nhờ vậy `CREATED` không thể đến sau `COD_COLLECTED`.

### M3 — Crash-and-Replay Proof

Lệnh: `python lab/tools/test_lab.py lab/tests/autograder -k m3 -q` (2 test đạt). Crash sau 4 thông điệp, trước khi commit offset.

| Lượt | Số dòng | Tổng COD (VND) | SHA-256 |
|---|---:|---:|---|
| 1. Merge không crash (golden) | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| 2. Merge có crash + replay | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| 3. Append không crash (baseline) | 12 | 7.850.000 | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` |
| 4. Append có crash + replay | 16 | 10.900.000 | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` |

- `merge_matches_golden = True`, `append_corrupted = True`, `replay_extra_rows = 4`.
- Chênh lệch do **kiểu sink append** (lượt 3 so với lượt 1): 12 − 5 = 7 dòng, 7.850.000 − 2.650.000 = 5.200.000 VND.
- Chênh lệch **tăng thêm do replay** (lượt 4 so với lượt 3): 16 − 12 = 4 dòng, 10.900.000 − 7.850.000 = 3.050.000 VND (= 4 thông điệp đầu theo LSN 101–104 bị ghi lại: 500.000 + 850.000 + 1.200.000 + 500.000).
- Edge test: crash sau 2 và sau 8 thông điệp đều cho merge khớp golden và cùng SHA-256.

 Consumer chạy at-least-once: ghi sink trước, commit offset sau (`template.py:222-232`). Nếu crash giữa hai bước thì offset chưa được commit, nên khi chạy lại, một số thông điệp bị xử lý hai lần. Merge vẫn an toàn nhờ ba cơ chế:

1. **Upsert theo `shipment_id`**: ghi lại thì chỉ cập nhật dòng cũ, không thêm dòng.
2. **Chặn LSN cũ**: chỉ ghi khi LSN mới ≥ LSN đang lưu (`excluded.last_lsn >= cod_settlement.last_lsn`), nên LSN cũ hơn bị bỏ qua. Bản trùng LX-2002 `lsn=109` có LSN bằng nên vẫn được ghi, nhưng ghi đúng giá trị cũ, kết quả không đổi.
3. **Delete watermark**: replay không làm dòng đã xóa (LX-2003) sống lại.

Vì vậy phép ghi là idempotent và lượt 2 cho cùng SHA-256 với golden.

Không commit offset trong `finally`, vì `finally` vẫn chạy khi có lỗi. Nếu chính lần ghi sink bị lỗi, offset của thông điệp đó vẫn bị commit, replay không đọc lại nó và dữ liệu mất mà không báo lỗi (mục 5: mất LX-2006). Với crash sau 4 thông điệp, lỗi này che giấu vấn đề: replay bỏ qua 4 thông điệp đã xử lý nên append trông "sạch" (12 dòng, `replay_extra_rows = 0`).

Cần lượt append không crash vì bản thân append đã có 12 dòng. Nếu so thẳng với golden thì toàn bộ 11 dòng chênh sẽ bị quy hết cho replay. Có baseline thì tách được hai phần: **+7 dòng / +5.200.000 VND do kiểu sink** và **+4 dòng / +3.050.000 VND do replay**.

### M4 — Replication Slot Hygiene

Lệnh: `python lab/tools/test_lab.py lab/tests/autograder -k m4 -q` (1 test đạt).

- Lag khi connector tạm dừng + 12 lần ghi noise: **50.918 byte** (> ngưỡng 32.768) → `alert_triggered = True`.
- Sau `resume_connector` + `emit_heartbeat`: lag = **0**.
- Sau `drop_replication_slot` + `reclaim_wal`: retained WAL = **0**.

Slot lưu vị trí connector đã xác nhận đọc, và Postgres phải giữ toàn bộ WAL từ vị trí đó trở đi. Nếu connector dừng mà slot vẫn còn, WAL sẽ tích lũy dần và có thể làm đầy đĩa DB. Trong bài, các lần ghi vào `audit_noise` (bảng không thuộc publication) làm WAL tăng mà vị trí xác nhận không tiến lên, nên lag đạt 50.918 byte, vượt ngưỡng 32.768.

- **Heartbeat**: dùng khi connector vẫn chạy nhưng các bảng được theo dõi ít thay đổi. Heartbeat ghi định kỳ vào một bảng thuộc publication để vị trí xác nhận tiến lên, nhờ đó WAL cũ được giải phóng.
- **Drop slot**: chỉ dùng khi ngừng hẳn CDC. Đổi lại, muốn bật lại CDC thì phải snapshot lại từ đầu.

Ở production nên đặt thêm `max_slot_wal_keep_size` và cảnh báo khi lag của slot tăng cao.

### M5 — Schema Evolution BACKWARD

Lệnh: `python lab/tools/test_lab.py lab/tests/autograder -k m5 -q` (2 test đạt).

| Schema | compatible | version | breaking_fields | Lý do |
|---|---|---|---|---|
| v1_baseline | True | 1 | — | Chưa có schema trước, đăng ký làm baseline |
| v2_additive_with_default | True | 2 | — | Thêm `cod_fee_vnd` có default |
| v3_breaking_required_no_default | False | None | `customs_clearance_code` | Trường mới bắt buộc, không default |
| v4_breaking_type_change | False | None | `cod_amount_vnd` | Đổi type `int` → `string` |

BACKWARD nghĩa là consumer dùng schema mới vẫn phải đọc được dữ liệu ghi bằng schema cũ, nhờ đó có thể nâng cấp consumer trước rồi mới đến producer.

- v2 thêm `cod_fee_vnd` có default. Bản ghi cũ thiếu trường này thì dùng giá trị mặc định, nên được chấp nhận.
- v3 thêm `customs_clearance_code` bắt buộc nhưng không có default. Bản ghi cũ không có giá trị nào để điền vào, nên bị từ chối (`template.py:415`).
- v4 đổi kiểu `cod_amount_vnd` từ `int` sang `string`. Dữ liệu cũ không giải mã được theo kiểu mới, nên bị từ chối (`template.py:424`).

Bộ kiểm chỉ có hai quy tắc trên. So với Avro/Schema Registry thật, nó chưa xét xóa trường, type promotion (`int → long`), union/nullable và alias, và chỉ có mode BACKWARD. Các mode FORWARD, FULL và `*_TRANSITIVE` đều chưa có.

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

Không thực hiện

## 4. Quyết định kỹ thuật

**Quyết định:** tính `append_corrupted` bằng cách so lượt append có crash với **lượt append không crash**, thay vì so với golden (`template.py:323`).

- **Đầu vào:** lượt 3 (append, không crash: 12 dòng, 7.850.000 VND) và lượt 4 (append, crash + replay: 16 dòng, 10.900.000 VND).
- **Đầu ra:** `append_corrupted = True`, `replay_extra_rows = 4`. Phần COD dư ra là 3.050.000 VND, đúng bằng tổng 4 thông điệp LSN 101–104 bị ghi lại.
- **Vì sao:** để đo riêng ảnh hưởng của replay. Nếu so với golden thì 11 dòng chênh lệch gộp cả lỗi do kiểu sink lẫn lỗi do replay.
- **Đánh đổi:** phải chạy thêm một lượt đối chứng và giả định lượt append không crash cho kết quả ổn định. Bù lại, kết luận "append không an toàn khi replay" có số liệu định lượng rõ ràng.

Điểm crash được đặt **sau khi ghi sink, trước khi commit offset**, tức tình huống xấu nhất của at-least-once. Nếu commit trước rồi mới ghi (at-most-once) thì không bị trùng khi replay, nhưng crash sẽ làm mất thông điệp.

## 5. Khó khăn và cách xử lý

Khi làm bài không gặp lỗi lớn. Để kiểm chứng M3, mình tái hiện lỗi **commit offset trong `finally`** với sự hỗ trợ của Claude Code (viết và chạy script trên bản sao `template.py` trong bộ nhớ, không sửa file thật).

- **Tái hiện:** viết lại `consume_batch_with_sink` để vòng `commit_offset` nằm trong `finally`; cho sink ném `ConnectionError` một lần khi ghi LSN 110 (LX-2006, sự kiện duy nhất của đơn này); bắt lỗi rồi gọi lại consumer để replay.
- **Kết quả:** code đúng cho 5 dòng; bản lỗi chỉ còn 4 dòng, **mất LX-2006**. Tổng COD vẫn 2.650.000 vì LX-2006 có COD = 0, nên chỉ kiểm tổng tiền thì không phát hiện ra lỗi.
- **Nguyên nhân:** `finally` vẫn chạy khi có lỗi, nên commit luôn offset của thông điệp ghi hỏng. Replay bỏ qua thông điệp đó, hệ thống thành at-most-once.
- **Sửa và kiểm tra:** chỉ commit sau khi xử lý xong batch, ngoài `try/finally` (`template.py:231-232`). Chạy lại thì tất cả test M3 và test biên PASSED.

## 6. Tự đánh giá và sử dụng AI

### Tự đánh giá theo docs/RUBRIC.md

Chạy lại trên commit `f40ffd6`: core `10 passed`, edge `18 passed`, `FROZEN OK: 17/17`. Engine, test và dữ liệu giữ nguyên so với commit gốc.

| CP | Hàm | Log test | Code | Điều kiện rubric → kết quả | Giải thích | Tự chấm |
|---|---|---|---|---|---|---:|
| **CP1 / M1** Delete Visibility | `run_delete_visibility_drill` | `-k m1`: 2 passed | `template.py:51-96` | Batch có 9 mã, không có LX-DEL-001, LX-HOP-001 chỉ còn `COD_COLLECTED` ✔; CDC có 1 `op="d"`, 1 tombstone, đủ `CREATED → IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED` ✔ | Mục 3 / M1 | 15/15 |
| **CP2 / M2** Transactional Outbox | `write_order_and_outbox_atomic`, `route_outbox_event` | `-k m2`: 3 passed | `template.py:118-131`, `149-156` | Commit: mỗi bảng 1 dòng ✔; lỗi: cả hai bảng rỗng ✔; topic `logix.outbox.event.Shipment`, key `LX-KEY-99`, headers `event_id`/`event_type`, 1 partition, đúng thứ tự ✔ | Mục 3 / M2 | 20/20 |
| **CP3 / M3** Crash-and-Replay Proof | `consume_batch_with_sink`, `run_crash_and_replay_proof` | `-k m3`: 2 passed; edge `test_append_control_isolates_replayed_rows`, `test_multiple_crashes…` passed | `template.py:186-233`, `262-329` | Merge sau replay: 5 dòng, 2.650.000 VND, SHA `f5f29671…fa56` trùng golden ✔; append 12 → 16 dòng (`replay_extra_rows = 4`) ✔; crash sau 2 / 8 thông điệp vẫn khớp golden (thêm) | Mục 3 / M3, mục 4 | 35/35 |
| **CP4 / M4** Replication Slot Hygiene | `run_slot_hygiene_drill` | `-k m4`: 1 passed | `template.py:347-372` | Lag 50.918 byte > 32.768 ✔; sau heartbeat lag = 0 ✔; sau drop slot + reclaim, retained WAL = 0 ✔ | Mục 3 / M4 | 15/15 |
| **CP5 / M5** Schema Evolution BACKWARD | `check_schema_evolution_backward` | `-k m5`: 2 passed | `template.py:399-445` | v1, v2 được nhận (version 1 → 2) ✔; v3 bị từ chối vì `customs_clearance_code`, v4 vì `cod_amount_vnd` int → string ✔; version không tăng khi bị từ chối ✔ | Mục 3 / M5 | 15/15 |
| | | | | | **Tổng** | **100/100** |

Hạn chế: kết quả chỉ được kiểm trong môi trường mô phỏng (SQLite thay WAL/slot, `LocalKafkaBroker`, bộ kiểm BACKWARD giản lược). Chưa chạy trên Postgres/Debezium/Kafka thật.

### Sử dụng AI

- **Claude Code (Claude Opus 5.5):** cài đặt các TODO 1–7 trong `lab/src/template.py`; chạy test và đối chiếu với rubric; dựng khung báo cáo và các bảng số liệu; gợi ý ý cho các phần giải thích; viết và chạy script tái hiện lỗi ở mục 5.
- **Tự kiểm chứng:** đọc lại code từng TODO; chạy `python lab/src/template.py` và đối chiếu số liệu với mục 3; tự cộng lại các phép tính chênh lệch ở M3; chạy lại pytest core/edge, kết quả khớp log đã lưu; chạy `check_frozen.py`.

## 7. Tài liệu tham khảo

- Tài liệu bài giảng Day 18 (Data Pipelines), Track 2, chương trình Đào tạo AI Thực chiến (VinUni), cohort 5, L3L4: <https://aithucchien.vinuni.edu.vn/path-player?courseid=ai20k-cohort-5-l34-t2&unit=6b08159744588ef02e05f1b8Unit>
- Tài liệu đi kèm repo lab: `docs/RUBRIC.md`.
