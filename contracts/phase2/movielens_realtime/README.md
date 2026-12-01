# Lane `movielens_realtime` (P4) — schema và fixture K0

| | |
| --- | --- |
| Contract | `DATA_CONTRACT_Phase2.md` bản **Phase2-3.0** (mục 3, 4, 5, 6, 6.2, 9, 11.1, 12); `schema_version = phase2-3.0` |
| Owner | P4 — Hiếu |
| Consumer | P4 (D4: `dv_d4_growth_current` không time field, `dv_d4_growth_history` time field `window_start`); P5 (publisher `analytics_growth_current`); P2 (query 8 ở K2) |
| Fixture `generated_at` | `2026-11-26T00:00:00Z` |
| Nhãn | **FIXTURE** — rating dựng tay để phát triển song song, **không phải** replay MovieLens thật. Mọi `analytics_run_id`/`snapshot_version` bắt đầu bằng `fixture-p4-` |

Index template tương ứng nằm ở `modules/elasticsearch/lanes/movielens_realtime/templates/`.

## Bốn bảng của lane

| Bảng | Loại | Grain / `_id` | Writer |
| --- | --- | --- | --- |
| `movie_realtime_stats` | source | `(movieId, window_start, window_size)`; `_id` literal `movieId\|window_start\|window_size` | Spark Streaming Module 05 (P4 nghiệm thu) |
| `genre_realtime` | source | `(genre, window_start, window_size)`; `_id` literal `genre\|window_start\|window_size` | Spark Streaming Module 05 (P4 nghiệm thu) |
| `analytics_growth` | analytics lịch sử | `(window_size, window_start, entity_type, entity_key)`; `_id = serialize_key_v1` | P4 Spark SQL, upsert theo full key |
| `analytics_growth_current` | analytics current | `(snapshot_version, window_size, entity_type, entity_key)`; physical `_id = serialize_key_v1(window_size, entity_type, entity_key)` | P4 build physical `analytics_growth_current-v<snapshot_version>`; P5 swap alias |

- Source template đúng **bằng** tập cột Spark Streaming ghi (`es_sink` bỏ `doc_id`) và schema `rt_movie`/`rt_genre`
  của reader dùng chung; mapping `dynamic=strict` nên thừa/thiếu field đều làm Bulk lỗi.
- `trending_score = (current_window_count - previous_window_count) / (previous_window_count + 1)`; previous là **đúng**
  `window_start - window_size` cùng entity/size, không phải window gần nhất.
- Thiếu previous: `previous_window_present=false`, `previous_window_count=null`, `trending_score=null` (không đổi thành 0).
- `title` chỉ là nhãn, lấy từ reference (`title_source = movie_reference/<ref_version>`); không có trong reference thì
  `title = title_source = null`. Dòng genre luôn `movieId = title = null`.
- **Mọi dòng analytics có cặp ID + name khác null** để dashboard dùng cả hai:
  - ID: `entity_key` (movieId dạng chuỗi hoặc tên genre); dòng movie có thêm `movieId`.
  - Name: `entity_name` = `title`; phim thiếu title thì là `MovieLens <movieId>` (cùng quy ước `TMDB <tmdbId>`
    của D5); dòng genre là tên genre.
  - `title` giữ đúng nhãn reference (nullable), không bị ghi đè bằng chuỗi fallback.
- `analytics_growth_current` = toàn bộ business field của history tại `W_s` + `snapshot_version`,
  `selected_window_start (= window_start)`, `source_complete_through`, `history_analytics_run_id`.
- Không có field `is_latest_window` (contract 2.1 và 6.2).
- `timeline_mode = replay_history` (giá trị dùng trong ví dụ của `modules/spark_sql/Huong_dan.md`; contract chưa liệt kê enum).

Pattern template: history dùng `analytics_growth`, `analytics_growth-*` và **không** dùng `analytics_growth*`. Lý do:
pattern đó cũng khớp `analytics_growth_current*`, và ES từ chối hai template cùng priority 200 khớp chung một tên index.
Physical names khớp role `movie_trend_spark_sql_p4` trong `common/roles/phase2_roles.json`.

## Thư mục

```text
contracts/phase2/movielens_realtime/
├── README.md
├── build_fixtures.py        sinh fixtures/ từ EVENTS + REFERENCE viết tay (nguồn sự thật duy nhất)
├── schemas/                 JSON Schema Draft 2020-12 cho 4 bảng (additionalProperties=false)
└── fixtures/
    ├── snapshots.json                                   history generation + mốc complete của từng snapshot đã publish
    ├── movie_realtime_stats.jsonl                       34 dòng
    ├── genre_realtime.jsonl                             54 dòng
    ├── analytics_growth.jsonl                           78 dòng (chỉ window complete tới 12:00Z)
    ├── analytics_growth_current.fixture-p4-s001.jsonl   15 dòng  READY
    └── analytics_growth_current.fixture-p4-s002.jsonl   22 dòng  READY (version mới nhất)
```

## Fixture phủ những ca nào (contract mục 9, P4)

Dữ liệu gốc là 25 rating ngày 2018-09-20 (trước T = `2018-10-01T00:00:00Z`, đúng bản chất replay) trên 6 phim:
218, 222, 227, 343, 590 (title/genre lấy từ `contracts/samples/movie-reference.sample.tsv`, ref `20261010-01e56f1d`)
và 999001 (cố ý không có trong reference).

| Artefact | `analytics_run_id` / snapshot | `source_complete_through` | W 10m | W 1h | `published_at` |
| --- | --- | --- | --- | --- | --- |
| Source (Spark Streaming) | — | — | — | — | `updated_at` `2026-11-26T00:00:00Z` |
| History `analytics_growth` | `fixture-p4-history-g1` | — | — | — | `2026-11-26T00:30:00Z` |
| Current | `fixture-p4-s001` (history g1) | `11:50Z` | `11:40` | `10:00` | `2026-11-26T01:00:00Z` |
| Current | `fixture-p4-s002` (history g1) | `12:00Z` | `11:50` | `11:00` | `2026-11-26T02:00:00Z` |

Lifecycle: source → history g1 → s001 → s002. Cả hai snapshot tham chiếu `history_analytics_run_id` là generation có
thật trong fixture, và generation đó được publish **trước** snapshot. History fixture chỉ chứa các cửa sổ đã complete
tới 12:00Z; s001 là phép chọn mốc cũ 11:50Z trên cùng generation để kiểm thử hai version và rollback.
Fixture chỉ lưu snapshot đã READY/publish. Các candidate lỗi (thiếu size 1h, thiếu entity type, thiếu một entity,
trùng khóa, chọn window chưa complete, business field lệch history, `selected_window_start` sai) được **dựng ngay trong
test** từ s002 và phải bị READY check từ chối; chúng không có `published_at` và không lưu thành file.

| Ca bắt buộc | Có trong fixture |
| --- | --- |
| Hai size | 10m và 1h; mỗi size cộng đủ 25 rating / 45 genre assignment |
| Window cũ / được chọn / chưa complete | 10m: 11:30 cũ, 11:50 chọn, 12:00 chưa complete. 1h: 09:00 cũ, 11:00 chọn, 12:00 chưa complete. Window 12:00 chỉ có trong source, không vào history hoặc current |
| Movie + genre | Mọi snapshot READY có cả `entity_type=movie` và `genre` ở cả hai size |
| Previous có | Ví dụ 10m s002: phim 222 current 3, previous 1, score 1,0; phim 218 current 1, previous 2, score −0,333 |
| Score = 0 khác null | Phim 227 10m s002 và phim 343 1h s002: current = previous nên score `0.0` |
| Previous thiếu | Phim 999001 10m có window 11:30 nhưng thiếu 11:40; phim 227 1h có 09:00 nhưng thiếu 10:00. Cả hai đều `present=false`, score `null` (không lấy window gần nhất) |
| UNKNOWN / thiếu title | Phim 999001 → genre `UNKNOWN`, `title=null` |
| Phim chỉ ở phía Batch (query 8) | Phim 590 chỉ có rating 09:41 và 09:48, trước T query 8 = 11:00 của P2: có ở phía Batch, không có cửa sổ RT nào >= T. Phim 999001 là ca ngược lại (chỉ ở phía RT) |
| Hai physical current versions | s001 và s002 trỏ window khác nhau nên rollback thấy rõ; `_id` của cùng entity giữ nguyên giữa các version |

**Kỳ trước thiếu = null, không có ca count = 0.** Source canonical chỉ sinh window có ít nhất 1 rating (Spark
Streaming groupBy; reader `rt_movie`/`rt_genre` khai báo `avg_rating` non-null). Vì vậy kỳ trước không có rating chính
là kỳ thiếu, với `present=false`, `previous_window_count=null` và `trending_score=null`. Schema analytics đặt
`previous_window_count >= 1` khi present, và test chặn mọi trường hợp tự đổi null thành 0. Câu "previous tồn tại và
count thật bằng 0" ở contract mục 5 không xảy ra được với mô hình dữ liệu hiện tại; cần P1 ghi change request vào
`DATA_CONTRACT_Phase2.md` mục 5/9 (lane P4 không tự sửa file contract).

## Lệnh

```bash
.venv/bin/pip install -r modules/spark_sql/requirements.txt                      # cần cho test so khớp reader/writer Spark
.venv/bin/python contracts/phase2/movielens_realtime/build_fixtures.py           # sinh lại fixtures/
.venv/bin/python contracts/phase2/movielens_realtime/build_fixtures.py --check   # kiểm fixtures/ khớp script
.venv/bin/python -m pytest modules/elasticsearch/tests/lanes -q                  # template + schema + fixture
.venv/bin/python -m pytest modules/spark_sql/tests/lanes/test_movielens_realtime_sql.py -q  # SQL + READY + query 7/8
```

Sửa `EVENTS` thì chạy lại cả `contracts/phase2/movie_batch/build_fixtures.py`, vì phía Batch query 8 của P2 được
tính từ fixture này.

### Nạp fixture vào Elasticsearch local (để dựng/thử D4)

Cần ES đang chạy theo `modules/elasticsearch/Huong_dan.md` (Secret + `.env` có `ES_*`, `make up`, `make forward`).

```bash
PYTHONPATH=. make -C modules/elasticsearch init-templates
.venv/bin/python -m modules.elasticsearch.lanes.movielens_realtime.load_fixtures --replace
```

Kết quả: `dev_p4_movie_realtime_stats` 34, `dev_p4_genre_realtime` 54, `dev_p4_analytics_growth` 78,
`dev_p4_analytics_growth_current-vfixture-p4-s001` 15, `dev_p4_analytics_growth_current-vfixture-p4-s002` 22 document.
Loader từ chối ghi nếu template chưa được cài. Chạy lại không nhân đôi document vì ghi đè theo `_id`.
Thêm `--with-query8-batch` để nạp cả phía Batch của query 8 (fixture P2) vào `dev_p4_movie_batch_stats-q8` (5) và
`dev_p4_movie_daily_stats-q8` (5), `_id` giống hệt loader của P2.

Loader **không** tạo alias: `ESClient.update_aliases` chỉ cho owner `admin`. Nếu cần alias dev để dựng D4 thì P5 trỏ
`dev_p4_analytics_growth_current` → `dev_p4_analytics_growth_current-vfixture-p4-s002`.

Truy vấn mẫu đúng cách D4 đọc:

| Panel D4 | Index | Lọc / aggregation |
| --- | --- | --- |
| Cửa sổ đã publish | current | đúng một `window_size`; `max(selected_window_start)` |
| Phim / thể loại biến động | current | đúng một `window_size` + `entity_type`; terms `entity_key` + `entity_name`, sort `trending_score`; hiện previous/present |
| Tra cứu lịch sử | `dev_p4_analytics_growth` | đúng một `window_size`; date histogram `window_start` với **absolute** range (vd. 2018-09-20), không dùng "Last 15 minutes" |

## Build analytics từ source (K2: P4.4, P4.6)

SQL ở `modules/spark_sql/lanes/movielens_realtime/sql/`, job ở `modules/spark_sql/lanes/movielens_realtime/job.py`.
Một lần chạy làm theo contract 6.2 / 11.1:

1. Đọc `rt_movie`, `rt_genre` và reference title. Trước khi tính, kiểm source:
   - size chỉ 10m/1h, cửa sổ align UTC và dài đúng size;
   - không trùng grain, `interaction_count = rating_count >= 1`, `avg_rating = round(sum/count, 4)`;
   - hai size cộng ra cùng số rating.
   Sai ở đâu thì dừng, không ghi gì.
2. `analytics_growth.sql`: mỗi source window một dòng. Previous là đúng `window_start - window_size`.
3. Chỉ upsert history có `window_end <= source_complete_through` theo full key. Sau đó đọc lại ES các document của generation này (`analytics_run_id`) và so số
   dòng, tổng với Spark.
4. `analytics_growth_current.sql` chạy trên đúng generation đó: `W_s = max(window_start)` với
   `window_end <= source_complete_through`.
5. READY check:
   - đủ hai size, đủ movie + genre, đúng W_s;
   - không có window chưa complete, không trùng khóa;
   - business field khớp history.
   Lỗi bất kỳ thì không tạo physical index.
6. Ghi physical `analytics_growth_current-v<snapshot_version>`. Tên index phải mới: version đã tồn tại thì bị từ chối.
   Sau khi ghi, đọc lại ES để chắc mỗi size chỉ có đúng một W. Cuối cùng ghi READY report.

Job **không** đổi alias. P5 chạy publisher dùng chung trên READY report.

```bash
# Dev: chạy trên fixture đã nạp vào dev_p4_ (ghi dev_p4_analytics_growth + dev_p4_analytics_growth_current-v<ver>)
.venv/bin/python -m modules.spark_sql.lanes.movielens_realtime.job \
  --source-complete-through 2018-09-20T12:00:00Z --complete-basis fixture_declared_watermark \
  --movie-index dev_p4_movie_realtime_stats --genre-index dev_p4_genre_realtime \
  --reference contracts/samples/movie-reference.sample.tsv --target-prefix dev_p4_    # thêm --dry-run để chỉ kiểm

# Canonical: đọc movie_realtime_stats / genre_realtime, reference data/prepared/reference/movie_reference.tsv
.venv/bin/python -m modules.spark_sql.lanes.movielens_realtime.job \
  --source-complete-through <mốc EOF/watermark> --complete-basis replay_eof
# P5 publish (atomic alias swap + hậu kiểm + tự rollback):
.venv/bin/python -m modules.elasticsearch.common.publication.versioned_publisher \
  publish --ready-report data/local/phase2/es_reports/p4_growth_current_ready_<ver>.json --dry-run
```

- `--source-complete-through` và `--complete-basis` (`replay_eof` | `watermark` | `fixture_declared_watermark`)
  là bắt buộc. Mốc complete không bao giờ lấy từ `updated_at` hay giờ máy.
- `--snapshot-version` mặc định là giờ UTC tới mili giây. History run là `growth-history-<ver>`, current run là
  `growth-current-<ver>`.
- `--io-mode` mặc định `fixture` (REST qua writer dùng chung). Lý do giống P2: `spark_session.py` chưa truyền cấu
  hình `es.*` đúng cách cho connector, nên `distributed` chưa dùng được.
- READY report nằm ở `data/local/phase2/es_reports/p4_growth_current_ready_<ver>.json` (dev:
  `dev_p4_growth_current_ready_<ver>.json`). Report gồm:
  - các trường `VersionedReadyReport` mà publisher đọc;
  - marker theo size × entity type: row count, tổng lượt, sha256, số dòng có/thiếu previous;
  - selected W, history generation, `source_complete_through` + `complete_basis` và tổng source.
- Report dev có alias `dev_p4_analytics_growth_current`. Alias này không nằm trong allowlist nên publisher từ chối
  (có test), tránh vô tình publish fixture lên alias thật.
- Job cũng từ chối tạo READY report canonical nếu một trong hai source index có tiền tố `dev_`.

Đã chạy end-to-end trên ES local với fixture:
- mốc 12:00 cho ra 22 document, W 11:50 / 11:00 (giống s002);
- mốc 11:50 cho ra 15 document, W 11:40 / 10:00 (giống s001);
- chạy lại thì history vẫn 78 document, không nhân đôi;
- dùng lại một `snapshot_version` đã có thì bị từ chối.

## Truy vấn bắt buộc của P4: query 7, 8 (contract mục 8.1)

SQL ở `sql/queries/`, hàm Python ở `modules/spark_sql/lanes/movielens_realtime/queries.py`. Kết quả không ghi index.

| # | Truy vấn | Cách tính |
| --- | --- | --- |
| 7 | Top tăng | `analytics_growth` của **đúng một** `window_size` + `window_start` + `entity_type`; xếp `trending_score` giảm dần, hòa thì `current_window_count` giảm dần rồi `movieId`/`entity_key` tăng. Previous thiếu: score NULL, **không có hạng**, chỉ hiện khi `--include-missing-previous` và đứng cuối |
| 8 | Batch vs RT | Batch: `batch_movie_daily` (< T). RT: `rt_movie` một size, `window_start >= T`, tùy chọn chỉ cửa sổ `window_end <= --rt-complete-through`. Ghép theo phim; `in_batch`/`in_realtime` cho biết phim có ở phía nào. Từ chối nếu hai source Batch khác run/T, một source có nhiều run/T hoặc cửa sổ RT cắt ngang T |

```bash
# Query 7: W lấy theo mốc complete (hoặc truyền --window-start)
.venv/bin/python -m modules.spark_sql.lanes.movielens_realtime.queries q07 --window-size 10m \
  --source-complete-through 2018-09-20T12:00:00Z --include-missing-previous \
  --movie-index dev_p4_movie_realtime_stats --genre-index dev_p4_genre_realtime \
  --reference contracts/samples/movie-reference.sample.tsv
# Query 8 trên fixture (cần load_fixtures --with-query8-batch)
.venv/bin/python -m modules.spark_sql.lanes.movielens_realtime.queries q08 --window-size 1h \
  --rt-complete-through 2018-09-20T12:00:00Z --movie-index dev_p4_movie_realtime_stats \
  --batch-daily-index dev_p4_movie_daily_stats-q8 --batch-movie-index dev_p4_movie_batch_stats-q8
```

Kết quả query 8 trên fixture, T = 11:00. 10m và 1h cho cùng kết quả:

| movieId | Batch (< T) | RT complete | Ghép complete | RT toàn bộ | Ghép toàn bộ |
| --- | ---: | ---: | ---: | ---: | ---: |
| 222 | 3 | 4 | 7 | 5 | 8 |
| 218 | 1 | 4 | 5 | 4 | 5 |
| 227 | 1 | 2 | 3 | 2 | 3 |
| 343 | 2 | 1 | 3 | 3 | 5 |
| 590 (chỉ Batch) | 2 | 0 | 2 | 0 | 2 |
| 999001 (chỉ RT) | 0 | 2 | 2 | 2 | 2 |
| **Tổng** | 9 | 13 | **22** | 16 | **25** |

Nếu cộng thẳng Batch với mọi cửa sổ mà không lọc T thì ra 34, tức đếm trùng đúng 9 lượt của phía Batch. Với T
thật `2018-10-01T00:00:00Z`, phía RT rỗng vì replay hiện có đều trước T (có test).

## D4: Data View và field cho người dựng dashboard

Hai Data View do P5 cấp ID trong `contracts/phase2/common/phase2_runtime_config.json`. Field đúng bằng template của
lane (mapping `dynamic=strict`):

| Data View | Alias | Time field | Dùng cho |
| --- | --- | --- | --- |
| `dv_d4_growth_current` | `analytics_growth_current` | **không có** | KPI, xếp hạng current (mỗi size đúng một W) |
| `dv_d4_growth_history` | `analytics_growth` | `window_start` | Tra cứu lịch sử, luôn dùng absolute time range |

| Field | Kiểu ES | Ý nghĩa / cách dùng trong Lens |
| --- | --- | --- |
| `window_size` | keyword | **Control bắt buộc, chọn đúng một** (10m / 1h); không cộng hai size |
| `entity_type` | keyword | movie / genre, để tách hai vùng của dashboard |
| `entity_key` | keyword | **Cột ID**, luôn khác null: movieId dạng chuỗi hoặc tên genre |
| `entity_name` | keyword | **Cột name**, luôn khác null: title; `MovieLens <movieId>` khi thiếu title; tên genre với dòng genre |
| `movieId` / `genre` | integer / keyword | Null theo entity type |
| `title`, `title.keyword` | text + keyword | Nhãn reference thật (`title_source` cho biết nguồn), nullable; dashboard dùng `entity_name` để không mất dòng |
| `current_window_count` | long | Số rating trong cửa sổ hiện tại; hiển thị bằng max/last value trên đúng một dòng |
| `previous_window_count` | long, nullable | Số rating của cửa sổ liền trước; **null = thiếu**, không hiện thành 0 |
| `previous_window_present` | boolean | Filter/badge "có kỳ trước" |
| `trending_score` | double, nullable | Sort/rank; **không** tạo lại bằng Lens Formula |
| `rating_count`, `rating_sum`, `avg_rating` | long, double, double | `avg_rating` đã tính sẵn từ sum/count; không average-of-averages |
| `window_start`, `window_end` | date | Cửa sổ nửa mở `[start, end)` theo event time |
| `selected_window_start`, `source_complete_through` | date | Chỉ có ở current: W đã chọn và mốc complete để hiện "dữ liệu tới …" |
| `snapshot_version`, `history_analytics_run_id`, `analytics_run_id`, `published_at`, `updated_at` | keyword / date | Provenance: phân biệt event time, processing (`updated_at`) và publish time |
| `timeline_mode` | keyword | `replay_history`: nhãn "replay lịch sử", không gọi là realtime hiện tại |

### Saved objects D4

D4 nằm trong bundle chung `modules/kibana/saved_objects/MovieTrend_Kibana_8.15.3.ndjson` (các object
`mt-p2-8153-d4*`, `dv_d4_*`). Quy tắc dưới đây được khóa bằng `modules/kibana/tests/test_d04_dashboard.py`:

| Panel | Cách dựng | Vì sao |
| --- | --- | --- |
| Control `window_size` | `singleSelect`, mặc định `10m` | Contract: đúng một size mỗi lần |
| KPI cửa sổ / current count | Dòng phụ `số size đang lọc: N` | Ai bấm xóa control thì thấy ngay N = 2 (đang trộn size) |
| KPI previous | Số entity có previous trên tổng entity | Không hiện N/A khi cửa sổ không có previous |
| Nguồn snapshot | `snapshot_version`, `timeline_mode`, history run, `source_complete_through`, `published_at` | Nhãn replay lịch sử và provenance |
| Bảng phim / thể loại | ID + tên + size + có previous + hiện tại + trước + score; top 10 theo score giảm dần | Không lọc bỏ dòng thiếu previous (Trước/Score hiện `-`, khác `0`); không lấy top theo alphabet |
| Lịch sử | Data View history, size/đối tượng lấy từ control, tách series `entity_type › window_size` | Không ghi cứng `10m`/`movie` trong query |

Ngày hiển thị dạng `YYYY-MM-DD HH:mm` (`fieldFormatMap` của hai Data View D4); múi giờ UTC do `kibana.yml`
(`dateFormat:tz`). Giới hạn còn lại: Kibana 8.15 vẫn cho bấm nút xóa của control, nên lúc đó KPI tính trên cả hai
size, còn bảng tách dòng theo cột Size.

Kiểm tay: import bundle vào Space `integration` (nơi bootstrap đã tạo `dv_*`; import vào Space khác thì Kibana đổi
ID và link điều hướng hỏng), mở D4, đổi control `10m`/`1h` và `movie`/`genre`.

## Số đối chứng với dữ liệu thật

| Bảng | Số dòng kỳ vọng |
| --- | --- |
| `movie_realtime_stats` | 201.627 (100.826 docs 10m + 100.801 docs 1h; mỗi size cộng 100.836 rating) |
| `genre_realtime` | 127.770 (77.500 docs 10m + 50.270 docs 1h; mỗi size cộng 274.480 genre assignment) |
| `analytics_growth` | 329.397 (= 201.627 + 127.770, một dòng cho mỗi source window) |

Kết quả thật (snapshot Spark Streaming `20261112T061340Z`, chạy trên ES local 2026-11-30; quy trình đầy đủ ở
[`docs/phase2/lanes/movielens_realtime/RUNBOOK.md`](../../../docs/phase2/lanes/movielens_realtime/RUNBOOK.md)):

| Bảng | Thực tế | Khớp |
| --- | --- | --- |
| `movie_realtime_stats` | 201.627 (100.826 + 100.801), mỗi size 100.836 rating | ✅ |
| `genre_realtime` | 127.770 (77.500 + 50.270), mỗi size 274.480 | ✅ |
| `analytics_growth` | 329.397 | ✅ |
| `analytics_growth_current-v20261130t081803843z` | 4 (W 10m `2018-09-24T14:20Z`, 1h `2018-09-24T14:00Z`) | READY, chưa swap alias |
| Query 8 (Batch run `20261030T020619Z`, T = 2018-10-01) | Batch 100.836, RT sau T 0 | ✅ |

- Source chỉ đạt **snapshot_pass** (`complete_basis = replay_eof`, `source_complete_through = 2018-09-24T15:00:00Z`),
  chưa live_pass.
- Cuối replay rất thưa nên current chỉ có 1 phim và 1 genre, đều thiếu previous.
- `avg_rating` của writer làm tròn HALF_UP (`F.round`). 123 dòng genre rơi đúng ca nửa (vd. 40,5/16 = 2,53125 → 2,5313),
  vì vậy các phép kiểm dùng HALF_UP chứ không dùng `round()` của Python.
