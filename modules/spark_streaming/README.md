# Module 05: Spark Structured Streaming (Speed Layer)

Tầng xử lý dữ liệu thời gian thực (**Speed Layer**) sử dụng **Spark Structured Streaming** trong kiến trúc **Lambda Architecture** của dự án phân tích xu hướng tương tác phim (Movie-Trend).

- **Phụ trách (Owner):** Thắng, Hiếu (Module 05). Phase 2: Hiếu (P4) phụ trách state bền vững và Bulk strict của nhánh movie-events cho live_pass (Kickoff P4.2/P4.3).
- **Vị trí hệ thống:** `modules/spark_streaming`
- **Môi trường mục tiêu:** 01 Ubuntu VM (8 GB RAM), hỗ trợ chạy trực tiếp trên Local / WSL2 hoặc triển khai lên **Kubernetes (k3s)** (namespace `bigdata`).
- **Hợp đồng dữ liệu:** Tuân thủ 100% [DATA_CONTRACT.md](../../DATA_CONTRACT.md) (Mục 5, 8, 11, 12, 16, 17, 21.4).

---

## 1. Kiến trúc & Vai trò trong Lambda Architecture

Module 05 chịu trách nhiệm tính toán các chỉ số thống kê tức thời (real-time views) với độ trễ thấp (micro-batch 15s - 30s) từ hai luồng sự kiện Kafka trước khi Batch Layer (Module 04 MapReduce) hoàn tất chu kỳ tính toán theo lô:

```mermaid
flowchart TD
    KAFKA[Kafka Broker: 127.0.0.1:9092] --> |topic: movie-events| S_MOVIE[Stream 1: Movie Events]
    KAFKA --> |topic: tmdb-snapshots| S_TMDB[Stream 2: TMDB Snapshots]

    REF[(Canonical Reference:\nmovie_reference.tsv)] -. Static Broadcast Join .-> S_GENRE[Explode Genres\n& Join Stats]

    subgraph Spark_Speed_Layer [Module 05: Spark Structured Streaming]
        S_MOVIE --> W1[Tumbling Windows: 10m & 1h\ntheo event_time UTC]
        W1 --> M_STATS[movie_realtime_stats]
        W1 --> S_GENRE --> G_STATS[genre_realtime]
        
        S_TMDB --> TMDB_DELTA[Tính prev_popularity\n& popularity_delta]
        TMDB_DELTA --> T_STATS[tmdb_realtime]
    end

    M_STATS --> ES[(Elasticsearch\nModule 06)]
    G_STATS --> ES
    T_STATS --> ES
    
    M_STATS -. Local output .-> OUT[data/test_data/*.jsonl]
    G_STATS -. Local output .-> OUT
    T_STATS -. Local output .-> OUT
```

### Các nguyên tắc nghiệp vụ cốt lõi:
1. **Window dựa trên `event_time` UTC:** Tuyệt đối không dùng thời gian máy chủ (`ingest_time` hay hệ thống). Cửa sổ thời gian được chốt theo 2 mốc MVP: **10 phút (`10m`)** và **1 giờ (`1h`)**.
2. **Static Broadcast LEFT JOIN với Canonical Reference:** Tách chuỗi `genres` (phân tách bởi dấu `|`) thành từng dòng độc lập, đồng thời ghi nhận và giám sát `join_miss_count` (số event không khớp `movieId`).
3. **Tracking TMDB Popularity Delta:** Duy trì trạng thái snapshot mới nhất của từng `tmdbId` qua các micro-batch, tự động tính độ biến thiên `popularity_delta = popularity - prev_popularity`.
4. **Idempotent Document ID:** Sinh Document ID định danh duy nhất (`movieId|window_start|window_size`, `genre|window_start|window_size`, `tmdbId`) để đảm bảo tính bất biến (idempotent) khi upsert vào Elasticsearch hoặc ghi file.

---

## 2. Cấu trúc thư mục Module

```text
modules/spark_streaming/
├── src/
│   ├── __init__.py
│   ├── transforms.py       # Logic lõi: parse, validate, tính window 10m/1h, join reference, delta TMDB
│   ├── es_sink.py          # Sink kết quả ra Elasticsearch _bulk API và file JSONL
│   ├── window_state.py     # State bền vững (SQLite) nhánh movie-events: dedup, tổng cửa sổ, last_batch_id
│   └── streaming_job.py    # Entrypoint điều phối (hỗ trợ cả mode sample và mode kafka)
├── tests/
│   ├── __init__.py
│   └── test_spark_streaming.py  # 4 bộ kiểm thử unit & acceptance tests (pytest)
│   ├── test_live_pass.py        # Phase 2 P4.2/P4.3: restart, replay, Bulk lỗi (offline)
│   └── test_kafka_integration.py # Kafka thật (cần broker 127.0.0.1:9092)
├── k8s/
│   └── 01-spark-streaming.yaml  # Manifest triển khai Deployment lên cụm k3s (namespace bigdata)
├── config.yaml             # Cấu hình tài nguyên (driver 768m, partitions 4), Kafka, HDFS & ES
├── Makefile                # Bộ điều khiển tiện lợi một chạm (setup, test, run-sample, run-kafka, clean)
├── requirements.txt        # Thư viện phụ thuộc: pyspark==3.5.1, pyyaml, pytest, jsonschema
└── README.md               # Tài liệu hướng dẫn sử dụng và kiểm thử
```

---

## 3. Chuẩn bị môi trường

Từ thư mục gốc dự án (`movie-trend/`), cài đặt các thư viện cần thiết vào virtualenv:

```bash
# Cài đặt thư viện phụ thuộc
make -C modules/spark_streaming setup
```
*(Makefile tự động nhận diện Python trong `.venv` tại `movie-trend/.venv` hoặc `bigdata_prj/.venv`).*

---

## 4. Hướng dẫn chạy thử nghiệm với dữ liệu mẫu (Sample Mode)

Chế độ **Sample Mode** cho phép bạn chạy kiểm thử toàn diện toàn bộ pipeline xử lý của Spark Structured Streaming ngay trên máy cục bộ bằng dữ liệu mẫu thật mà không cần khởi động Kafka, HDFS hay Kubernetes.

### Bước 4.1: Chạy toàn bộ Unit & Acceptance Tests (Pytest)
```bash
make -C modules/spark_streaming test
```
*Kết quả:* Chạy 4 test case kiểm tra chặt chẽ:
- Parse & schema validation cho `movie-events` (cách ly bản ghi hỏng).
- Tính toán window 10m & 1h cho `movie_realtime_stats`.
- Broadcast join với `movie_reference.tsv`, explode genre và kiểm tra `join_miss_count`.
- Tính toán `popularity_delta` cho `tmdb-snapshots`.

### Bước 4.2: Chạy trực tiếp Pipeline trên tập dữ liệu mẫu
```bash
make -C modules/spark_streaming run-sample
```
Lệnh này sẽ:
1. Đọc 3 file dữ liệu mẫu từ `data/test_data/`:
   - `movie-events.sample.jsonl` (20 sự kiện tương tác thật).
   - `movie-reference.sample.tsv` (20 phim tham chiếu chuẩn).
   - `tmdb-snapshots.sample.jsonl` (20 snapshot trending TMDB).
2. Xử lý toàn diện: parse, dedup, tính cửa sổ 10m/1h, static join reference, tính delta popularity TMDB.
3. Xuất kết quả chuẩn hóa ra thư mục `data/test_data/`.

---

## 5. Kiểm tra kết quả đầu ra

Sau khi chạy `make run-sample`, kiểm tra 3 file kết quả được sinh ra trong `data/test_data/`:

```bash
# 1. Thống kê tương tác phim theo cửa sổ 10m và 1h (40 dòng = 20 phim x 2 cửa sổ)
head -n 5 data/test_data/movie_realtime_stats.jsonl

# 2. Thống kê theo thể loại sau khi nổ nhỏ từ reference (32 dòng = 16 genres x 2 cửa sổ)
head -n 5 data/test_data/genre_realtime.jsonl

# 3. Thống kê TMDB kèm biến thiên độ phổ biến (20 dòng)
head -n 5 data/test_data/tmdb_realtime.jsonl
```

### Dọn dẹp sau khi kiểm thử:
```bash
make -C modules/spark_streaming clean
```
> **Lưu ý:** Lệnh `clean` chỉ dọn sạch các file kết quả và thư mục checkpoint tạm, **bảo toàn nguyên vẹn** 3 file input mẫu trong `data/test_data/`.

---

## 6. Chạy với Kafka Ingestion thật (Liên thông Module 02 -> Module 05)

### Bước 6.1: Kiểm thử tự động với Kafka thật (Integration Tests)

Chạy bộ kiểm thử tự động đọc trực tiếp từ Kafka Broker thật (`127.0.0.1:9092`) với cơ chế `trigger(availableNow=True)`:

```bash
make -C modules/spark_streaming integration
```
*Kết quả xác nhận:*
- Đọc stream từ topic `movie-events` thật, xác thực schema, dedup `event_id`, tính cửa sổ 10m/1h và static join canonical reference.
- Đọc stream từ topic `tmdb-snapshots` thật và tính `popularity_delta`.

### Bước 6.2: Khởi động Spark Structured Streaming lắng nghe liên tục

Khi muốn chạy lắng nghe trực tiếp thời gian thực:

```bash
# 1. Khởi động Kafka Broker cục bộ (Module 02)
make -C modules/kafka_ingestion start

# 2. Tạo topics nếu chưa có
make -C modules/kafka_ingestion topics

# 3. Phát luồng sự kiện vào Kafka
make -C modules/kafka_ingestion replay RATE=100 BATCH_SIZE=50 LIMIT=500

# 4. Khởi động Spark Structured Streaming lắng nghe Kafka (nhấn Ctrl+C để dừng êm)
make -C modules/spark_streaming run-kafka
```

Spark sẽ bắt đầu lắng nghe hai topics `movie-events` và `tmdb-snapshots`, xử lý từng micro-batch (15s/30s) và liên tục cập nhật kết quả vào `data/test_data/` cũng như upsert vào Elasticsearch (nếu có).

---

## 7. Phase 2 · live_pass nhánh movie-events (P4.2/P4.3)

`DATA_CONTRACT_Phase2.md` mục 11.1 và mục 12 bắt nhánh movie-events phải giữ đúng count qua restart, replay và Bulk lỗi
trước khi được gọi là `live_pass`.

| Trước | Sau |
| --- | --- |
| Bulk có item lỗi / mất kết nối: warning rồi chạy tiếp, checkpoint vẫn tiến | `es_sink.bulk_upsert_elasticsearch(strict=True)` mặc định ném lỗi → micro-batch fail, Spark không commit batch, restart chạy lại đúng batch đó |
| `seen_movie_event_ids`, state cửa sổ trong RAM: restart thì count giảm (ghi đè bằng số mới), event trùng bị cộng lại | `src/window_state.py`: SQLite lưu event_id đã thấy, tổng tuyệt đối từng cửa sổ, `last_batch_id`; mỗi micro-batch một transaction, ghi state **trước** khi ghi ES |
| Spark chạy lại batch đã ghi một phần có thể cộng hai lần | `batch_id == last_batch_id` → không cộng lại, chỉ ghi lại các document của batch đó bằng giá trị tuyệt đối |
| Mất state mà checkpoint còn (hoặc ngược lại): không ai biết | `ensure_state_matches_checkpoint`: so query id trong `<checkpoint>/metadata` với state; lệch → `StateMismatchError`, không chạy |

- **State** mặc định ở `data/local/spark_streaming/state/movie_window_state.sqlite3`; đổi bằng `--state-dir` hoặc
  `SPARK_STATE_DIR`.
- **Không xóa riêng state hoặc checkpoint `movie_events`.** Muốn chạy lại từ đầu thì xóa cả hai cùng source trên ES rồi
  replay.
- **k8s cần sửa trước khi chạy:** checkpoint và state phải ở cùng một volume bền vững (PVC). Checkpoint HDFS (manifest
  hiện tại) bị từ chối, vì pod restart sẽ mất state trên đĩa container trong khi checkpoint HDFS vẫn còn.
- **Nhánh TMDB (P5)** vẫn giữ state trong RAM như trước. Nhánh này chỉ nhận thêm `es_sink` strict.

Kiểm thử:

```bash
SPARK_LOCAL_IP=127.0.0.1 .venv/bin/python -m pytest -q modules/spark_streaming/tests/test_live_pass.py   # offline
make -s -C modules/kafka_ingestion start                                                    # Kafka local
make -C modules/spark_streaming integration                                                 # Kafka thật
```

- `test_live_pass.py` (12 test) chạy trên nguồn stream file, mỗi file là một micro-batch, với checkpoint Spark thật.
  Các ca: restart giữa các batch; event trùng xuyên restart; ghi ES lỗi rồi chạy lại batch; mất state; reset
  checkpoint; checkpoint remote; HALF_UP; `es_sink` strict.
- `test_kafka_integration.py::test_movie_state_survives_restart_and_bulk_failure_with_real_kafka` làm cùng kịch bản
  trên Kafka thật, với topic riêng tạo rồi xóa.
- Hai test Kafka cũ đọc topic `movie-events` / `tmdb-snapshots` có sẵn, nên cần topic còn dữ liệu. Retention của Kafka
  xóa bản ghi cũ, và khi đó hai test này fail vì không có batch nào.

## 8. Triển khai lên Kubernetes (k3s)

Khi hạ tầng k3s đã sẵn sàng:

```bash
# Triển khai Pod Spark Streaming lên namespace bigdata
make -C modules/spark_streaming up

# Xem trạng thái Pod
make -C modules/spark_streaming status

# Xem log xử lý trực tiếp
make -C modules/spark_streaming logs

# Gỡ bỏ Deployment
make -C modules/spark_streaming down
```

---

## 9. Xử lý sự cố thường gặp (Troubleshooting)

| Dấu hiệu | Nguyên nhân | Cách khắc phục |
| :--- | :--- | :--- |
| `WARN Utils: Your hostname resolves to a loopback address` | WSL2 gán hostname về IP loopback | `Makefile` đã tự động thêm `SPARK_LOCAL_IP=127.0.0.1`. |
| `Cannot connect to Elasticsearch at localhost:9200` | Module 06 (Elasticsearch) chưa khởi chạy | Đây là cảnh báo kết nối thông thường; pipeline vẫn ghi file kết quả bình thường ra `data/test_data/`. |
| `pyspark / java not found` | Chưa cài đặt Java 8/11/17 trên môi trường WSL | Cài đặt OpenJDK: `sudo apt update && sudo apt install -y openjdk-11-jdk`. |
| `Checkpoint directory conflict` | Cấu hình offset Kafka bị lệch khi phát lại dữ liệu | Chạy `make -C modules/spark_streaming clean` để xóa thư mục checkpoint tạm và chạy lại. |
