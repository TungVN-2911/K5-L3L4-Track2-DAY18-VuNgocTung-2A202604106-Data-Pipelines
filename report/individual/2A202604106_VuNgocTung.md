# Báo cáo cá nhân — Lab 18

## 1. Thông tin

- Họ và tên: Vũ Ngọc Tùng
- MSSV: 2A202604106
- Lớp: L3L4 Track 2
- Repo bài nộp: https://github.com/TungVN-2911/K5-L3L4-Track2-DAY18-VuNgocTung-2A202604106-Data-Pipelines
- Commit được nộp: `0093b19` (commit code `lab/src/template.py` và log `lab/results/*`; báo cáo cá nhân được commit kế tiếp trên nhánh `main`)
- Python, hệ điều hành và phiên bản dependency thực tế: Python 3.12.10, Windows 11 (`Windows-11-10.0.26200-SP0`), `pytest 9.2.0`

## 2. Tóm tắt cách làm

Luồng dữ liệu của Lab 18 mô phỏng một pipeline CDC hoàn chỉnh từ OLTP đến analytical sink:

1. **Nguồn OLTP & WAL / Replication Slot (`SourceDatabase`)**: Mọi thao tác `INSERT` (`c`), `UPDATE` (`u`), `DELETE` (`d`) trên bảng nguồn được ghi nối tiếp vào `wal_log` với số thứ tự `lsn` tăng dần. Replication slot đọc các bản ghi thuộc publication (`cod_shipments`, `outbox_events`, `debezium_heartbeat`) và đóng gói thành Debezium CDC envelope gồm `op`, `before`, `after`, `lsn`, `ts_ms`; riêng thao tác `DELETE` phát thêm một bản ghi tombstone (`value=None`).
2. **Transactional Outbox & Partition Routing**: Thay vì ghi DB rồi gọi Kafka trực tiếp (dễ gây lỗi dual write), đơn hàng trong `cod_shipments` và sự kiện trong `outbox_events` được ghi trong cùng một SQLite ACID transaction (`with db.transaction():`) để cùng commit hoặc cùng rollback. Sau đó, hàm định tuyến mô phỏng Outbox Event Router đưa sự kiện vào topic `logix.outbox.event.<aggregatetype>` với Kafka key bằng `aggregateid` (`shipment_id`), dùng MD5 key partitioning để bảo toàn thứ tự sự kiện của từng vận đơn trong một partition.
3. **Consumer & Bốn lượt đối chứng Crash-and-Replay (M3)**: Consumer đọc message theo thứ tự LSN (`poll_ordered_by_lsn`), ghi xuống sink **trước** khi commit offset (at-least-once). Bốn lượt đối chứng gồm **Merge không crash (Golden Run)**, **Merge crash & replay**, **Append không crash (Baseline)** và **Append crash & replay** cho phép tách riêng sai lệch do bản chất sink append-only khỏi sai lệch tăng thêm do replay. Kết quả cho thấy Merge sink bảo toàn chính xác số dòng (`5`), tổng COD (`2.650.000` VND) và SHA-256 sau replay, trong khi Append sink đã sai ngay ở baseline (`12` dòng) và bị cộng thêm `4` dòng trùng sau replay (`16` dòng).
4. **Replication Slot Hygiene & Schema Evolution**: Diễn tập phát hiện WAL retention phình to khi connector tạm dừng mà chưa drop slot, sau đó xử lý bằng `emit_heartbeat` (khi tiếp tục dùng CDC) hoặc `drop_replication_slot` + `reclaim_wal` (khi ngưng hẳn); cuối cùng cài đặt kiểm duyệt tương thích `BACKWARD` trên `LocalSchemaRegistry`.

**Trạng thái & giới hạn mô phỏng:** Hoàn thành đủ CP0–CP5 (`check_frozen.py` báo `FROZEN OK: 17/17`, toàn bộ `33/33` test đạt). Toàn bộ engine chạy cục bộ bằng SQLite in-memory và Python stdlib để mô phỏng PostgreSQL WAL, Debezium, Kafka broker và Schema Registry; do đó bài lab kiểm chứng chính xác logic CDC, transaction, idempotency và schema check nhưng không phản ánh đầy đủ cơ chế phân tán đa node, network partition, độ bền đĩa hay hiệu năng I/O của cụm production thực tế.

## 3. Kết quả và bằng chứng

- Code bài làm: [`lab/src/template.py`](../../lab/src/template.py)
- Log core M1–M5: [`lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt) — `10 passed in 0.06s`
- Log kiểm tra biên + FROZEN: [`lab/results/pytest-edge.txt`](../../lab/results/pytest-edge.txt) — `18 passed in 1.98s`
- Kiểm tra toàn bộ suite (`python lab/tools/test_lab.py -q`): `33 passed in 3.38s`
- Kiểm tra file khóa (`python lab/tools/check_frozen.py`): `FROZEN OK: 17/17 protected files match.`

### M1 — Delete Visibility

- Lệnh kiểm tra: `python lab/tools/test_lab.py lab/tests/autograder -k m1 -q` (`2/2 passed`)
- Hàm thực hiện: `run_delete_visibility_drill`
- Quan sát thực tế:
  - **Nightly batch** (`extract_nightly_batch(since_ts_ms=0)`): trả về 9 vận đơn (`LX-1001` đến `LX-1008` và `LX-HOP-001`); `batch_saw_delete=False` (`LX-DEL-001` không có trong `batch_shipment_ids`), `batch_saw_intermediate_failed=False` (`LX-HOP-001` chỉ còn trạng thái cuối `COD_COLLECTED`).
  - **Log-based CDC** (`read_cdc_events("logix_m1_slot", include_tombstones=True)`): thu được 1 sự kiện delete (`op='d'`, `lsn=14`, `after=None`, `before.shipment_id='LX-DEL-001'`), 1 bản ghi tombstone (`key='LX-DEL-001'`, `value=None`), và đầy đủ chuỗi chuyển trạng thái của `LX-HOP-001`: `CREATED → IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED`.
- Giải thích:
  - **Vì sao batch không thấy hard-delete và trạng thái `DELIVERY_FAILED`:** `extract_nightly_batch` truy vấn `SELECT * FROM cod_shipments WHERE updated_at_ms >= ?` trên bảng trạng thái hiện hành tại thời điểm chạy. Lệnh `DELETE` xóa hẳn dòng `LX-DEL-001` khỏi bảng nên truy vấn snapshot không thể nhìn thấy; còn các lệnh `UPDATE` ghi đè trực tiếp cột `status` và `updated_at_ms` trên cùng bản ghi `LX-HOP-001`, khiến các trạng thái trung gian (`IN_TRANSIT`, `DELIVERY_FAILED`) biến mất trước khi batch đọc.
  - **Vai trò của tombstone và lý do phải kiểm tra `value is None`:** Trong Kafka, tombstone (`key=shipment_id`, `value=None`) báo cho **log compaction** biết key đó đã bị xóa để compaction có thể dọn sạch toàn bộ bản ghi cũ của key này sau thời gian lưu giữ, tránh phình dung lượng topic. Vì `value` của tombstone là `None`, consumer bắt buộc kiểm tra `e["value"] is not None` trước khi đọc `e["value"]["op"]` hay `after`, nếu không sẽ văng `TypeError`.
  - **Hậu quả nghiệp vụ nếu đối soát COD chỉ dựa vào batch:** Doanh nghiệp sẽ mất dấu hoàn toàn vận đơn `LX-DEL-001` (trị giá `1.500.000` VND) mà không phân biệt được "chưa từng phát sinh" với "đã bị xóa cứng", đồng thời không thống kê được các lần giao thất bại (`DELIVERY_FAILED`) để theo dõi SLA bưu cục hay kiểm tra bất thường giao nhận.

### M2 — Transactional Outbox

- Lệnh kiểm tra: `python lab/tools/test_lab.py lab/tests/autograder -k m2 -q` (`3/3 passed`)
- Hàm thực hiện: `write_order_and_outbox_atomic`, `route_outbox_event`
- Quan sát thực tế:
  - **Ghi thành công** (`fail_after_order=False`): hàm trả về `True`; `cod_shipments` có 1 dòng (`LX-OBX-01`), `outbox_events` có 1 dòng (`aggregateid='LX-OBX-01'`).
  - **Tiêm lỗi giữa hai lần ghi** (`fail_after_order=True`): `RuntimeError` được raise sau `insert_shipment` và trước `insert_outbox_event`; sau rollback cả `cod_shipments` và `outbox_events` đều còn `0` dòng.
  - **Outbox Event Router** (`route_outbox_event`): 3 sự kiện của `LX-KEY-99` (`CREATED`, `IN_TRANSIT`, `COD_COLLECTED`) được đẩy vào cùng topic `logix.outbox.event.Shipment`, `key='LX-KEY-99'`, cùng partition `4` (offset `0, 1, 2`), giữ đúng thứ tự và có headers `{"event_id": ..., "event_type": ...}`.
- Giải thích:
  - **Vấn đề Dual Write:** Khi ứng dụng ghi vào DB rồi mới gọi trực tiếp Kafka producer ở ngoài transaction, hai hệ thống không có giao dịch nguyên tử chung. Nếu ghi DB thành công nhưng gọi Kafka lỗi (mất mạng, broker timeout, crash giữa chừng), DB có đơn hàng nhưng Kafka mất sự kiện (hoặc ngược lại), làm dữ liệu giữa OLTP và các service hạ lưu lệch nhau.
  - **Cơ chế rollback đồng thời của `with db.transaction():`:** Trong `SourceDatabase.transaction()`, khối ngoài cùng thực thi `BEGIN` và bật cờ `self._in_tx = True`. Hai hàm `insert_shipment` và `insert_outbox_event` khi gọi `with self.transaction():` bên trong thấy `_in_tx` đang bật nên tái sử dụng chung transaction đó thay vì tự `COMMIT`. Khi `RuntimeError` xảy ra, khối ngoài cùng chạy `ROLLBACK`, hủy toàn bộ bản ghi `cod_shipments` (và dòng WAL tương ứng) đã ghi trước đó.
  - **Đảm bảo thứ tự bằng `key = aggregateid`:** `LocalKafkaBroker.partition_for_key` băm `key` theo MD5 để chọn partition, nên mọi sự kiện của cùng một vận đơn (`aggregateid`) luôn đi vào cùng một partition và xếp FIFO theo offset. Tuy nhiên, thứ tự **giữa các vận đơn khác nhau không được đảm bảo**, vì hai `shipment_id` khác nhau có thể rơi vào các partition khác nhau và được consumer đọc với tốc độ khác nhau.

### M3 — Crash-and-Replay Proof

- Lệnh kiểm tra: `python lab/tools/test_lab.py lab/tests/autograder -k m3 -q` (`2/2 passed`; kết hợp các test biên M3 trong `lab/tests/test_edge_cases.py`: `5/5 passed`)
- Hàm thực hiện: `consume_batch_with_sink`, `run_crash_and_replay_proof` (`crash_after_n=4`)
- Số liệu thực tế trên 14 bản ghi của `lab/raw-data/logix_cod_events.jsonl` (gồm 6 `c`, 6 `u` trong đó có 1 bản trùng `LX-2002` tại `lsn=109`, 1 `d` của `LX-2003` tại `lsn=108`, và 1 tombstone `value=None` của `LX-2003`):

| Lượt đối chứng | Số dòng | Tổng COD (VND) | SHA-256 |
|---|---:|---:|---|
| Merge không crash (golden) | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Merge có crash + replay | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Append không crash (baseline) | 12 | 7.850.000 | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` |
| Append có crash + replay | 16 | 10.900.000 | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` |

- Các cờ kiểm chứng: `merge_matches_golden=True`, `append_corrupted=True`, `replay_extra_rows=4`.
- Test biên liên quan đều đạt: crash tại `crash_after_n=2` và `crash_after_n=8` đều khớp hoàn toàn SHA-256 của Golden Run; batch chỉ chứa 1 tombstone xử lý `processed=1`, `row_count=0` và commit offset sạch; stale/equal LSN không ghi đè hoặc hồi sinh dòng đã xóa.
- Giải thích và phân tách hai nguồn sai số:
  1. **Sai số do bản chất Append sink (Golden 5 dòng / `2.650.000` VND → Append baseline 12 dòng / `7.850.000` VND):** Ngay cả khi **không xảy ra crash**, `CodSinkTable(mode='append')` chỉ chạy `INSERT` mù và bỏ qua `op='d'`. Do đó, toàn bộ 12 sự kiện `c`/`u` trong 14 message đều bị chèn thành dòng riêng: mỗi `UPDATE` thêm một bản sao mới (`LX-2001` thành 3 dòng, `LX-2004` thành 2 dòng, `LX-2005` thành 2 dòng), bản trùng `LX-2002` (`lsn=109`) thành thêm 1 dòng dư (`LX-2002` tổng 3 dòng), và sự kiện xóa `LX-2003` (`lsn=108`) bị bỏ qua nên dòng `LX-2003` (`1.200.000` VND) vẫn nằm lại trong bảng.
  2. **Sai số tăng thêm do replay (`replay_extra_rows = 4`, Append baseline 12 dòng / `7.850.000` VND → Append crash & replay 16 dòng / `10.900.000` VND, tăng `+3.050.000` VND):** Vì `consume_batch_with_sink` ghi sink **trước** khi commit offset, khi crash xảy ra ở `crash_after_n=4`, 4 message đầu tiên theo thứ tự LSN là `LX-2001` (`c`, lsn 101, `500.000`), `LX-2002` (`c`, lsn 102, `850.000`), `LX-2003` (`c`, lsn 103, `1.200.000`) và `LX-2001` (`u`, lsn 104, `500.000`) đã được ghi vào sink nhưng offset của các partition vẫn chưa được commit (vẫn ở `0`). Khi khởi động lại và replay từ offset `0`, 4 message này bị `INSERT` lại lần nữa, tạo ra đúng `4` dòng tăng thêm và `+3.050.000` VND tiền COD bị nhân đôi. Nhờ có lượt Append baseline đối chứng, ta tách bạch được phần sai lệch do replay (`+4` dòng) khỏi phần sai lệch vốn có của Append (`+7` dòng).
  3. **Vì sao Merge sink khớp Golden Run sau replay:** `CodSinkTable(mode='merge')` đảm bảo tính idempotent qua 3 lớp: (i) `ON CONFLICT(shipment_id) DO UPDATE` gộp mọi sự kiện cùng `shipment_id` về một dòng duy nhất; (ii) LSN guard (`WHERE excluded.last_lsn >= cod_settlement.last_lsn`) chặn replay có LSN cũ hoặc trùng lặp (`lsn=109`) không làm sai lệch trạng thái mới hơn; (iii) delete watermark (`_delete_lsn['LX-2003'] = 108`) chặn mọi `upsert_shipment` có `lsn <= 108` trong lúc replay làm hồi sinh vận đơn đã xóa.
  4. **At-least-once so với exactly-once và rủi ro commit offset trước:** At-least-once chấp nhận gửi/xử lý lại message sau crash để đổi lấy việc không mất dữ liệu (đòi hỏi sink phải idempotent), còn exactly-once yêu cầu ghi sink và cập nhật offset gắn chặt trong cùng ranh giới giao dịch nguyên tử hoặc deduplication đầu-cuối. Nếu commit offset **trước** khi ghi sink rồi crash trước khi ghi xong xuống DB, lần chạy lại sẽ bỏ qua các offset đã commit và gây **mất dữ liệu vĩnh viễn**.
  5. **Vì sao tombstone vẫn tính là đã xử lý và commit offset:** Tombstone vẫn chiếm một `offset` hợp lệ trong partition Kafka. Nếu bỏ qua tombstone mà không tăng `processed` và cập nhật `next_offsets[msg.partition] = msg.offset + 1`, consumer sẽ không bao giờ tiến qua offset của tombstone và bị đọc lặp vô hạn trong các lần poll kế tiếp.

### M4 — Replication Slot Hygiene

- Lệnh kiểm tra: `python lab/tools/test_lab.py lab/tests/autograder -k m4 -q` (`1/1 passed`)
- Hàm thực hiện: `run_slot_hygiene_drill` (`wal_alert_threshold_bytes=32768`, `noise_writes=12`)
- Quan sát thực tế: `lag_while_paused_bytes=50918` (`> 32768` nên `alert_triggered=True`), `lag_after_heartbeat_bytes=0`, `retained_wal_after_drop_bytes=0`.
- Giải thích:
  - **Vì sao slot giữ lại cả WAL của bảng không thuộc publication (`audit_noise`):** WAL là nhật ký tuần tự chung của toàn bộ database cluster. Replication slot chỉ ghi nhớ một vị trí `confirmed_flush_lsn`; khi connector tạm dừng (`active=0`), `confirmed_flush_lsn` đứng yên tại `0`, nên mọi bản ghi WAL phát sinh sau đó — dù đến từ bảng `audit_noise` có `in_publication=0` — đều nằm ở `lsn > confirmed_flush_lsn` và bị giữ lại (`50.918` byte) để bảo toàn chuỗi WAL liên tục cho slot.
  - **Cơ chế Heartbeat và lý do phải `resume_connector` trước:** Khi lưu lượng ghi chỉ rơi vào bảng ngoài publication, connector không nhận được CDC event nào để cập nhật `confirmed_flush_lsn`. `emit_heartbeat` thực hiện upsert vào bảng `debezium_heartbeat` (có nằm trong `PUBLICATION_TABLES`), tạo một LSN mới (`hb_lsn`) ở cuối WAL để connector tiêu thụ và đẩy `confirmed_flush_lsn = hb_lsn`, đưa `lag_after_heartbeat_bytes` về `0`. Phải gọi `resume_connector` trước vì chỉ khi slot đang hoạt động (`active=1`), connector mới đọc được sự kiện heartbeat và được phép nâng `confirmed_flush_lsn`.
  - **Khi nào nên drop slot, mất gì khi drop và giám sát chỉ số nào trên production:** Chỉ dùng `drop_replication_slot` khi chắc chắn ngừng hẳn pipeline CDC đó hoặc chấp nhận snapshot lại toàn bộ nguồn để cứu ổ đĩa WAL. Sau khi drop slot và `reclaim_wal`, toàn bộ WAL chưa giữ được giải phóng (`retained_wal_after_drop_bytes=0`), đồng nghĩa **mất mốc LSN theo dõi**: nếu kết nối lại sau đó, các thay đổi ở giữa sẽ không còn trong WAL và bắt buộc phải chạy snapshot lại. Trên production cần giám sát độ trễ byte của slot (`pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)` và `confirmed_flush_lsn`), trạng thái `active` trong `pg_replication_slots`, dung lượng ổ đĩa `pg_wal`, và cấu hình giới hạn bảo vệ `max_slot_wal_keep_size`.

### M5 — Schema Evolution BACKWARD

- Lệnh kiểm tra: `python lab/tools/test_lab.py lab/tests/autograder -k m5 -q` (`2/2 passed`)
- Hàm thực hiện: `check_schema_evolution_backward` (subject `logix.public.cod_shipments-value`)
- Quan sát thực tế:

| Schema | `compatible` | `registered_version` | `breaking_fields` | Lý do thực tế trả về |
|---|---|---|---|---|
| `v1_baseline` | `True` | `1` | `[]` | Chưa có schema trước đó → đăng ký baseline |
| `v2_additive_with_default` | `True` | `2` | `[]` | Thêm `cod_fee_vnd` (`int`, `required=False`, `default=0`) — tương thích BACKWARD với v1 |
| `v3_breaking_required_no_default` | `False` | `None` | `['customs_clearance_code']` | Trường mới `customs_clearance_code` là `required=True` nhưng không có `default` |
| `v4_breaking_type_change` | `False` | `None` | `['cod_amount_vnd']` | Trường `cod_amount_vnd` đổi kiểu từ `'int'` sang `'string'` |

- Giải thích:
  - **Ý nghĩa `BACKWARD` và lý do trường mới cần `default`:** Tương thích `BACKWARD` nghĩa là **consumer dùng schema mới có thể đọc được dữ liệu cũ do producer ghi theo schema cũ**. Khi thêm trường mới (`cod_fee_vnd`) ở `v2`, các message cũ tạo theo `v1` không có trường này; nhờ có `default=0` (và `required=False`), consumer mới tự điền giá trị mặc định khi đọc dữ liệu cũ. Ở `v3`, `customs_clearance_code` là bắt buộc (`required=True`) và không có `default`, nên consumer mới không thể đọc bản ghi `v1`/`v2` → bị từ chối và `registered_version` giữ nguyên ở `2`.
  - **Vì sao đổi type là breaking:** Ở `v4`, `cod_amount_vnd` đổi từ `int` sang `string`; consumer dùng `v4` sẽ kỳ vọng chuỗi nhưng dữ liệu cũ `v1`/`v2` mang số nguyên, dẫn tới lỗi giải mã hoặc sai logic xử lý → vi phạm tương thích `BACKWARD`.
  - **Điểm đã giản lược so với Avro / Schema Registry production:** Bộ kiểm cục bộ chỉ đối chiếu với schema mới nhất (`get_latest_schema`, không phải `BACKWARD_TRANSITIVE`) trên hai quy tắc cơ bản: thêm field bắt buộc thiếu `default` và đổi chuỗi `type`. Nó chưa bao quát các quy tắc thực tế của Avro/Schema Registry như cho phép xóa field cũ trong `BACKWARD`, đổi tên/alias, nâng cấp kiểu hợp lệ (type promotion `int → long`, `float → double`), kiểu `union` (`["null", "string"]`), kiểm tra kiểu giá trị `default` có khớp `type` của field hay schema lồng nhau (`record`, `array`, `enum`).

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

Đã đọc đối chiếu bộ cấu hình tham khảo trong `docs/references/docker/` (chỉ nghiên cứu cấu hình, không chạy cụm Docker/dbt thật và không cộng điểm theo `docs/RUBRIC.md`):

- [`docker-compose.yml`](../../docs/references/docker/docker-compose.yml): PostgreSQL 18 bật `wal_level=logical`, `max_wal_senders=10`, `max_replication_slots=10`, và `max_slot_wal_keep_size=2GB` (giới hạn WAL giữ lại cho slot khi connector kẹt — tương ứng bài toán M4); Apache Kafka `4.3.0` chạy **KRaft-only** (`KAFKA_PROCESS_ROLES: broker,controller`, bỏ hoàn toàn ZooKeeper); Debezium Connect `3.7.0.Final`.
- [`debezium-postgres-connector.json`](../../docs/references/docker/debezium-postgres-connector.json): dùng `plugin.name: pgoutput`, `publication.name: logix_pub`, `slot.name: logix_cod_slot`, `table.include.list` gồm `public.cod_shipments,public.outbox_events,public.debezium_heartbeat` (khớp `SourceDatabase.PUBLICATION_TABLES`); bật `tombstones.on.delete: true` (M1), `heartbeat.interval.ms: 30000` + `heartbeat.action.query` ghi vào `public.debezium_heartbeat` (M4), `signal.data.collection: public.debezium_signal`; và SMT `io.debezium.transforms.outbox.EventRouter` lọc theo predicate `TopicNameMatches` (`logix\\.public\\.outbox_events`) để route sang `logix.outbox.event.${routedByValue}` theo `aggregatetype` với key `aggregateid` (khớp `route_outbox_event` ở M2).
- [`dbt_fct_cod_settlement.sql`](../../docs/references/docker/dbt_fct_cod_settlement.sql): model `incremental` với `incremental_strategy='merge'` và `unique_key='shipment_id'` (khớp `CodSinkTable(mode='merge')` ở M3), `on_schema_change='append_new_columns'` (cho phép tiếp nhận cột mới an toàn như `v2` ở M5), lọc `where op is not null` để loại tombstone trước khi deduplicate bằng `row_number() over (partition by shipment_id order by lsn desc, ts_ms desc)` và chỉ giữ `rn = 1` (tương ứng LSN guard).

## 4. Quyết định kỹ thuật

**Quyết định được chọn:** Giữ đúng ngữ nghĩa **at-least-once** trong `consume_batch_with_sink` — ghi toàn bộ thao tác vào `CodSinkTable` **trước**, chỉ gọi `broker.commit_offset` sau khi kết thúc vòng lặp (không đặt `commit_offset` trong khối `finally`), kết hợp sink `merge` có LSN guard và delete watermark.

- **Đầu vào / đầu ra:** Đầu vào là luồng message chưa commit từ `broker.poll_ordered_by_lsn(topic, group_id)`; đầu ra là các dòng trong `cod_settlement`, số message `processed`, và tập offset `msg.offset + 1` được commit cho từng partition đã đọc khi batch không crash.
- **Đánh đổi:** Cách làm này chấp nhận khả năng các message đã xử lý trước thời điểm crash bị **gửi lại và thực thi lại** (duplicate delivery), đổi lấy đảm bảo **không bao giờ mất dữ liệu**. Hệ quả là tầng sink bắt buộc phải idempotent (`merge` theo khóa chính `shipment_id` + `last_lsn >=` + `_delete_lsn`); nếu dùng sink `append` thì replay sẽ làm hỏng dữ liệu ngay lập tức (`+4` dòng ở M3). Ngược lại, nếu chọn commit offset trước khi ghi sink (hoặc commit trong `finally` dù crash), ta tránh được replay nhưng đánh đổi bằng rủi ro **mất cập nhật hoặc mất lệnh xóa** vĩnh viễn khi process sập giữa batch.
- **Phân biệt production và engine mô phỏng:**
  - Trong **production** (Kafka consumer / Kafka Connect / Flink / dbt), việc poll diễn ra theo từng batch trên từng partition độc lập; thường có cơ chế checkpoint định kỳ, Kafka transactions (read-process-write) hoặc lưu offset trong cùng DB transaction với bảng sink để giảm phạm vi replay hoặc đạt effectively-once.
  - Trong **engine mô phỏng của Lab 18**, `poll_ordered_by_lsn` gom toàn bộ message chưa commit của topic trên RAM và sắp xếp theo `(lsn, partition, offset)`, còn `commit_offset` chỉ gọi một lần duy nhất ở cuối hàm; do đó khi tiêm lỗi tại `crash_after_n=4`, cả 4 message đầu đều chưa được commit offset nào để minh họa rõ cơ chế replay.

## 5. Khó khăn và cách xử lý

1. **Xử lý bản ghi tombstone (`value=None`) và cập nhật offset trong `consume_batch_with_sink`:**
   - *Vấn đề:* Trong `lab/raw-data/logix_cod_events.jsonl` có bản ghi tombstone của `LX-2003` (`{"key": "LX-2003", "value": null}`), và bộ test biên có case `test_tombstone_only_batch_does_not_crash_consumer`. Nếu đọc thẳng `msg.value["op"]` trước khi kiểm tra `None` sẽ gặp `TypeError`; còn nếu `continue` sớm trước bước tăng `processed` và cập nhật `next_offsets`, offset của tombstone sẽ không được commit.
   - *Cách xử lý & kiểm chứng:* Kiểm tra `if value is not None:` trước khi đọc payload và gọi sink, sau đó vẫn thực hiện `processed += 1` và cập nhật `next_offsets[msg.partition]` cho mọi message kể cả tombstone. Kiểm chứng bằng `test_tombstone_only_batch_does_not_crash_consumer` (trả về `processed == 1`, `sink.row_count() == 0`, `poll_all_uncommitted == []`).
2. **Tách biệt hai loại sai lệch ở M3 (Append baseline vs Append replay):**
   - *Vấn đề:* Nếu chỉ so sánh trực tiếp Merge Golden (`5` dòng) với Append Crash & Replay (`16` dòng), dễ quy nhầm toàn bộ chênh lệch `11` dòng là do crash/replay.
   - *Cách xử lý & kiểm chứng:* Chạy đủ 4 lượt trên các `_fresh_broker()` độc lập trong `run_crash_and_replay_proof`, giữ nguyên bản ghi trùng `lsn=109` khi nạp dữ liệu, nhờ đó xác minh được Append không crash đã lệch sẵn `12` dòng (`7.850.000` VND) và crash/replay tại `crash_after_n=4` làm tăng thêm đúng `4` dòng (`+3.050.000` VND).
3. **Khác biệt cú pháp shell trên Windows PowerShell:**
   - *Vấn đề:* Khi chạy các lệnh kiểm tra nối tiếp bằng `&&` trên Windows PowerShell gặp lỗi parser (`The token '&&' is not a valid statement separator in this version`).
   - *Cách xử lý:* Tách từng lệnh hoặc dùng dấu `;` trong PowerShell, đồng thời dùng đúng lệnh `Tee-Object` như hướng dẫn trong `docs/student_guide.md` để xuất log chuẩn vào `lab/results/pytest-core.txt` và `lab/results/pytest-edge.txt`.

## 6. Tự đánh giá và sử dụng AI

| Tiêu chí (`docs/RUBRIC.md`) | Điểm tối đa | Kết quả kiểm tra | Tự đánh giá |
|---|---:|---|---|
| CP1 / M1 Delete Visibility | 15 | 2/2 passed | 15/15 |
| CP2 / M2 Transactional Outbox | 20 | 3/3 passed | 20/20 |
| CP3 / M3 Crash-and-Replay | 35 | 2/2 passed (+ 5/5 edge) | 35/35 |
| CP4 / M4 Slot Hygiene | 15 | 1/1 passed | 15/15 |
| CP5 / M5 Schema BACKWARD | 15 | 2/2 passed | 15/15 |
| **Tổng cộng** | **100** | **33/33 passed (`FROZEN OK: 17/17`)** | **100/100** |

- **Mức độ tự tin khi vấn đáp:** Tự tin giải thích cơ chế WAL/CDC vs batch, transaction lồng trong `SourceDatabase` và Outbox router, 4 lượt đối chứng M3 cùng LSN guard/delete watermark, cơ chế slot giữ WAL và heartbeat trong M4, cũng như quy tắc `BACKWARD` ở M5. Điểm cần ôn thêm nếu được hỏi mở rộng là các quy tắc tương thích phức tạp hơn trên Confluent Schema Registry thực tế (Avro union, type promotion, `BACKWARD_TRANSITIVE`).
- **Khai báo sử dụng AI (theo `docs/RULES.md`):**
  - *Công cụ AI sử dụng:* Trợ lý AI lập trình (Antigravity / Gemini 4 Hydrogen) cùng khung dàn ý ban đầu trong workspace.
  - *Mục đích sử dụng:* Hỗ trợ rà soát logic `lab/src/template.py` so với `lab/src/pipeline_engine.py`, đối chiếu cấu hình tham khảo Docker/dbt, tổng hợp số liệu từ log kiểm thử và hỗ trợ biên tập trình bày báo cáo cá nhân này.
  - *Cách tự kiểm chứng:* Đã trực tiếp chạy `python lab/tools/check_frozen.py` (`FROZEN OK: 17/17 protected files match.`), `python lab/src/template.py`, `python lab/tools/test_lab.py -q` (`33 passed in 3.38s`), chạy trích xuất trực tiếp giá trị trả về của M1–M5 và đối chiếu thủ công từng dòng trong `lab/raw-data/logix_cod_events.jsonl` để xác nhận đúng số dòng (`5`, `12`, `16`), tổng tiền COD (`2.650.000`, `7.850.000`, `10.900.000` VND) và SHA-256.

## 7. Tài liệu tham khảo

- Tài liệu và cấu hình tham khảo trong repository:
  - [`README.md`](../../README.md), [`docs/CHECKPOINTS.md`](../../docs/CHECKPOINTS.md), [`docs/exercises.md`](../../docs/exercises.md), [`docs/student_guide.md`](../../docs/student_guide.md), [`docs/RUBRIC.md`](../../docs/RUBRIC.md), [`docs/RULES.md`](../../docs/RULES.md), [`docs/SUBMISSION.md`](../../docs/SUBMISSION.md), [`docs/references/README.md`](../../docs/references/README.md)
  - [`docs/references/docker/docker-compose.yml`](../../docs/references/docker/docker-compose.yml), [`docs/references/docker/debezium-postgres-connector.json`](../../docs/references/docker/debezium-postgres-connector.json), [`docs/references/docker/dbt_fct_cod_settlement.sql`](../../docs/references/docker/dbt_fct_cod_settlement.sql)
- Tài liệu chính thức bên ngoài được dẫn từ `docs/references/README.md`:
  - PostgreSQL Logical Decoding Explanation: https://www.postgresql.org/docs/current/logicaldecoding-explanation.html
  - Debezium Outbox Event Router SMT: https://debezium.io/documentation/reference/stable/transformations/outbox-event-router.html
