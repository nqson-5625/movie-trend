# Runbook lane `movielens_realtime` (P4): source → growth history/current → READY

Phạm vi: K1 (source snapshot_pass) và K2 (analytics_growth, analytics_growth_current, query 7/8). Mọi lệnh dưới đây
đã chạy trên ES 8.15.3 local (k3s, namespace `bigdata`) ngày 2026-11-30. Dashboard D4 (K3) không nằm trong runbook
này. Contract: `DATA_CONTRACT_Phase2.md` mục 3, 6.2, 7.2, 11.1, 12. Chạy mọi lệnh từ gốc repo.

## 0. Chuẩn bị (một lần)

```bash
kubectl get pod -n bigdata elasticsearch-0            # chưa có: tạo Secret + make -C modules/elasticsearch up (Huong_dan.md)
make -C modules/elasticsearch forward                 # terminal riêng, giữ chạy
PYTHONPATH=. make -C modules/elasticsearch init-templates
PYTHONPATH=. make -C modules/elasticsearch init-roles
PYTHONPATH=. make -C modules/elasticsearch health     # phải "ok": true
```

`.env` phải có `ES_HTTP_URL`, `ES_USERNAME`, `ES_PASSWORD`. Spark chạy bằng `.venv/bin/python` (đã thử với
Python 3.14 + PySpark 3.5.1). Với dữ liệu thật, đặt `SPARK_DRIVER_MEMORY=2g`.

## 1. K1: source snapshot (P4.1)

Output Spark Streaming (Module 05) của một lần replay MovieLens nằm ở
`data/local/spark_streaming/snapshot_id=<updated_at lớn nhất>/`. Thư mục này đã gitignore, không commit.

```bash
D=data/local/spark_streaming/snapshot_id=20261112T061340Z
.venv/bin/python -m modules.elasticsearch.lanes.movielens_realtime.source_snapshot manifest "$D"
.venv/bin/python -m modules.elasticsearch.lanes.movielens_realtime.source_snapshot load "$D"
```

Lệnh `manifest` kiểm từng dòng như writer canonical và đối soát với số của contract mục 2, rồi ghi
`$D/manifest.json` (có sha256 từng file):
- field đúng bộ của writer;
- size 10m/1h, cửa sổ align UTC;
- không trùng grain;
- `avg = round(sum/count, 4)` HALF_UP.

Lệnh `load`:
- từ chối nếu file đã đổi so với manifest;
- ghi `movie_realtime_stats` / `genre_realtime` với `_id` literal `key|window_start|window_size`, giống hệt Spark
  Streaming;
- đọc lại ES, so số dòng và tổng theo size;
- ghi `data/local/phase2/es_reports/p4_source_<snapshot_id>.json`.

Kết quả snapshot `20261112T061340Z`:

| Source | Document | 10m | 1h | Tổng mỗi size |
| --- | ---: | ---: | ---: | ---: |
| `movie_realtime_stats` | 201.627 | 100.826 | 100.801 | 100.836 rating |
| `genre_realtime` | 127.770 | 77.500 | 50.270 | 274.480 genre assignment |

`source_complete_through = 2018-09-24T15:00:00Z`, `complete_basis = replay_eof`. Replay đã chạy hết và mỗi size
cộng đủ toàn bộ 100.836 rating của MovieLens, nên mọi cửa sổ đều complete.

Trạng thái: chỉ là **snapshot_pass**. `live_pass` = false cho tới khi có test restart, replay lại và Bulk lỗi trên
luồng Kafka thật (contract G1B). Lệnh này không chứng minh live_pass.

- Thử trên namespace dev: `load "$D" --target-prefix dev_p4_ --replace`.
- Không có `--replace` cho source canonical: source chứa document ngoài snapshot thì `load` báo lỗi, không tự xóa.

## 2. K2: build history + current (P4.4, P4.6)

```bash
SPARK_DRIVER_MEMORY=2g .venv/bin/python -m modules.spark_sql.lanes.movielens_realtime.job \
  --source-report data/local/phase2/es_reports/p4_source_20261112T061340Z.json        # thêm --dry-run để chỉ kiểm
```

`--source-report` cung cấp index nguồn, `source_complete_through` và `complete_basis`. Không có report thì phải truyền
`--source-complete-through` và `--complete-basis` (`replay_eof` | `watermark` | `fixture_declared_watermark`). Mốc
complete không bao giờ lấy từ `updated_at` hay giờ máy.

| Bước | Kiểm | Lỗi thì |
| --- | --- | --- |
| Source | size, align, khóa, count, avg, hai size cộng bằng nhau | dừng, không ghi gì |
| History → `analytics_growth` | upsert theo full key; đọc lại ES: số dòng + tổng của `growth-history-<ver>` | dừng, không tạo current |
| Current SQL | W_s theo mốc complete; READY check: đủ 2 size × 2 entity type, đúng W_s, không trùng khóa, khớp history | dừng, không tạo physical |
| Physical `analytics_growth_current-v<ver>` | tên mới (`create_index` require_absent); đọc lại ES: count, tổng, đúng 1 W mỗi size | ghi `p4_growth_current_rejected_<ver>.json` (REJECTED), không READY |
| READY report | `p4_growth_current_ready_<ver>.json` | — |

Lần chạy thật (version `20261130t081803843z`, khoảng 1 phút):
- history 329.397 document;
- current 4 document, W 10m = `2018-09-24T14:20:00Z`, W 1h = `2018-09-24T14:00:00Z`: phim 162 "Crumb (1994)" và
  genre Documentary, đều thiếu previous nên score null.

Cuối timeline replay rất thưa (2018-09-19..24 chỉ có 1–7 rating mỗi ngày), nên đây là kết quả đúng, không phải lỗi.

### snapshot_version

- Mặc định là giờ UTC tới mili giây (`YYYYMMDDtHHMMSSmmmz`), có thể đặt bằng `--snapshot-version`.
- Một version chỉ dùng một lần: đã có physical index, kể cả bản REJECTED, thì job từ chối ngay, trước khi ghi.
- History run id là `growth-history-<ver>`, current run id là `growth-current-<ver>`.

### Chạy lại (restart job, replay cùng source)

- Chạy lại job với version mới là an toàn: history giữ đúng số dòng (upsert theo `_id`), business field không đổi, chỉ
  `analytics_run_id`/`published_at` chuyển sang generation mới.
- Physical current của version cũ không bị đụng tới, nên vẫn rollback về được.
- Đã kiểm bằng test (`test_rerun_on_same_source_neither_duplicates_nor_loses_history`) và chạy tay trên ES.

## 3. Publish và rollback (lệnh do P5 chạy)

Job P4 không đổi alias. Khi có READY report:

```bash
R=data/local/phase2/es_reports/p4_growth_current_ready_<ver>.json
.venv/bin/python -m modules.elasticsearch.common.publication.versioned_publisher publish --ready-report "$R" --dry-run
.venv/bin/python -m modules.elasticsearch.common.publication.versioned_publisher publish --ready-report "$R"
# rollback về các target trước đó (file publisher tự ghi trước khi swap):
.venv/bin/python -m modules.elasticsearch.common.publication.versioned_publisher rollback \
  --snapshot data/local/phase2/es_reports/rollback_analytics_growth_current_<ver>.json
```

Publisher kiểm:
- allowlist (chỉ `analytics_growth_current`; report dev `dev_p4_...` bị từ chối);
- `status=READY`, row count, mapping fields, searchability;
- swap trong một request `_aliases`, đọc lại alias và count;
- hậu kiểm lỗi thì tự rollback.

Report REJECTED không bao giờ qua được bước kiểm. History không bị rollback theo current.

Đã chạy `--dry-run` với version thật ở trên: action `add analytics_growth_current → ...-v20261130t081803843z`,
count 4, searchable. Chưa chạy swap thật (thuộc P5).

## 4. Query 7, 8 (P4.5)

```bash
# Query 7: một size, một cửa sổ; --source-complete-through để lấy W hiện tại, hoặc --window-start
SPARK_DRIVER_MEMORY=2g .venv/bin/python -m modules.spark_sql.lanes.movielens_realtime.queries q07 \
  --window-size 1h --window-start 2005-01-10T23:00:00Z --include-missing-previous
# Query 8: phía Batch là physical source của một Batch run
SPARK_DRIVER_MEMORY=2g .venv/bin/python -m modules.spark_sql.lanes.movielens_realtime.queries q08 \
  --window-size 1h --rt-complete-through 2018-09-24T15:00:00Z \
  --batch-daily-index <movie_daily_stats_<run>> --batch-movie-index <movie_batch_stats_<run>>
```

Query 8 trên dữ liệu thật dùng Batch run `20261030T020619Z`. Run này lấy từ HDFS `/tmp/m4-demo`, cùng
T = 2018-10-01, và được nạp bằng loader P2 vào `dev_p2_*_20261030t020619z`. Kết quả:
- Batch 100.836, RT 0, ghép 100.836 cho cả 10m và 1h;
- phía RT sau T rỗng đúng như contract mục 8.1.

## 5. Ba loại thời gian (hiển thị cho người xem)

| Field | Nghĩa |
| --- | --- |
| `window_start`, `window_end` | Event time của rating (replay lịch sử 1996–2018), không phải giờ xử lý |
| `updated_at` | Giờ Spark Streaming xử lý (2026-11-12) |
| `published_at`, `snapshot_version` | Giờ build physical version (trước READY) |
| `source_complete_through` | Mốc event time đã chứng minh complete |

`timeline_mode = replay_history`: D4 phải gọi đây là replay lịch sử, không gọi là realtime hiện tại, và không dùng
"Last 15 minutes".

## 6. Sự cố thường gặp

| Hiện tượng | Nguyên nhân | Cách xử lý |
| --- | --- | --- |
| `manifest` báo `avg_rating khác ... HALF_UP` | Dòng thật sự sai (writer HALF_UP đã được xử lý đúng) | Xem lại output Module 05 |
| `load` báo ES có document ngoài snapshot | Source canonical đã có dữ liệu khác (writer khác) | Không xóa canonical; đối chiếu với owner Module 05 |
| Job báo `chưa có index template` | Chưa `init-templates` hoặc template cũ | `PYTHONPATH=. make -C modules/elasticsearch init-templates` |
| Job báo `Chưa có cửa sổ complete ... size [...]` | Mốc complete quá sớm cho một size | Dùng mốc đúng; không build nửa bộ |
| Job báo version `đã tồn tại` | Dùng lại `--snapshot-version` | Bỏ tham số (tự sinh) hoặc đặt version mới |
| `[REJECTED]` | Bulk item lỗi / đọc lại ES lệch sau khi tạo physical | Sửa nguyên nhân, chạy lại với version mới; không publish version REJECTED |
| `Ignoring non-Spark config property: es.*` | Cấu hình connector của `spark_session.py` (P5) | Dùng `--io-mode fixture` (mặc định) |

## 7. Chưa thuộc runbook này

- live_pass của Module 05 (P4.2, P4.3): code đã sửa (state movie-events bền vững bằng SQLite, `es_sink` strict
  ném lỗi khi Bulk lỗi; xem `modules/spark_streaming/README.md` mục 7) và có test restart/replay/Bulk lỗi trên Kafka
  thật. Chưa gắn `live_pass` cho tới khi chạy replay đầy đủ 100.836 event có restart giữa chừng và manifest k8s để
  checkpoint + state trên PVC.
- Dashboard D4 và saved objects (K3).
