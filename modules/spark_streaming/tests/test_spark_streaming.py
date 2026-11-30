"""
test_spark_streaming.py - Kiểm thử tự động Module 05 theo Mục 11 & 21.4 DATA_CONTRACT.md.
Đọc dữ liệu mẫu trực tiếp từ movie-trend/data/test_data/ và xuất kết quả ra movie-trend/data/test_data/.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest
import requests

PROJECT_ROOT = Path(__file__).resolve().parents[3]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

TEST_DATA_DIR = PROJECT_ROOT / "data" / "test_data"

from modules.elasticsearch.common.config.es_client import BulkItemError, BulkResult, ESClient

from ..src import es_sink
from ..src.es_sink import bulk_upsert_elasticsearch, merge_window_stats
from ..src.streaming_job import create_spark_session, run_sample_mode
from ..src.transforms import (
    compute_genre_realtime,
    compute_movie_realtime_stats,
    compute_tmdb_realtime,
    load_canonical_reference,
    parse_and_validate_movie_events,
)


@pytest.fixture(scope="module")
def spark():
    session = create_spark_session(app_name="test-module05-speed", master="local[2]")
    yield session
    session.stop()


def test_event_time_window_and_dedup(spark):
    """
    Kiểm tra:
    1. Cửa sổ thời gian phải tính theo event_time (1996), KHÔNG tính theo ingest_time (2026).
    2. Hai bản ghi trùng event_id phải được dedup còn 1.
    3. Bản ghi có rating > 5.0 phải bị đẩy sang quarantine.
    """
    events = [
        json.dumps({
            "schema_version": "1.0",
            "event_id": "a" * 64,
            "source": "movielens",
            "userId": 10,
            "movieId": 22,
            "rating": 4.0,
            "event_time": "1996-03-29T18:32:00Z",
            "ingest_time": "2026-10-22T10:00:00Z",
        }),
        json.dumps({
            "schema_version": "1.0",
            "event_id": "a" * 64,
            "source": "movielens",
            "userId": 10,
            "movieId": 22,
            "rating": 4.0,
            "event_time": "1996-03-29T18:32:00Z",
            "ingest_time": "2026-10-22T10:01:00Z",
        }),
        json.dumps({
            "schema_version": "1.0",
            "event_id": "b" * 64,
            "source": "movielens",
            "userId": 11,
            "movieId": 22,
            "rating": 5.0,
            "event_time": "1996-03-29T18:35:00Z",
            "ingest_time": "2026-10-22T11:00:00Z",
        }),
        json.dumps({
            "schema_version": "1.0",
            "event_id": "c" * 64,
            "source": "movielens",
            "userId": 12,
            "movieId": 22,
            "rating": 9.0,
            "event_time": "1996-03-29T18:36:00Z",
            "ingest_time": "2026-10-22T11:00:00Z",
        }),
    ]

    raw_df = spark.createDataFrame([(e,) for e in events], ["value"])
    valid_df, quarantine_df = parse_and_validate_movie_events(raw_df)

    assert valid_df.count() == 2
    assert quarantine_df.count() == 1

    stats_10m = compute_movie_realtime_stats(valid_df, "10m").collect()
    assert len(stats_10m) == 1
    row = stats_10m[0]
    assert row["movieId"] == 22
    assert row["window_start"] == "1996-03-29T18:30:00Z"
    assert row["window_end"] == "1996-03-29T18:40:00Z"
    assert row["window_size"] == "10m"
    assert row["interaction_count"] == 2
    assert row["rating_count"] == 2
    assert row["rating_sum"] == 9.0
    assert row["avg_rating"] == 4.5
    assert row["doc_id"] == "22|1996-03-29T18:30:00Z|10m"


def test_static_join_with_canonical_reference(spark):
    """
    Kiểm tra static join với data/test_data/movie-reference.sample.tsv:
    - movieId=22 có genres 'Crime|Drama|Horror|Mystery|Thriller' (5 genres).
    - movieId=999999 không có trong reference -> gán genre 'UNKNOWN' và join_miss_count == 1.
    """
    ref_path = str(TEST_DATA_DIR / "movie-reference.sample.tsv")
    ref_df = load_canonical_reference(spark, ref_path)

    events = [
        json.dumps({
            "schema_version": "1.0",
            "event_id": "d" * 64,
            "source": "movielens",
            "userId": 1,
            "movieId": 22,
            "rating": 4.0,
            "event_time": "1996-03-29T18:36:55Z",
            "ingest_time": "2026-10-08T11:29:28Z",
        }),
        json.dumps({
            "schema_version": "1.0",
            "event_id": "e" * 64,
            "source": "movielens",
            "userId": 2,
            "movieId": 999999,
            "rating": 3.0,
            "event_time": "1996-03-29T18:37:00Z",
            "ingest_time": "2026-10-08T11:29:28Z",
        }),
    ]
    raw_df = spark.createDataFrame([(e,) for e in events], ["value"])
    valid_df, _ = parse_and_validate_movie_events(raw_df)

    genre_df, miss_count = compute_genre_realtime(valid_df, ref_df, "10m")
    assert miss_count == 1

    genres_map = {r["genre"]: r["interaction_count"] for r in genre_df.collect()}
    for g in ("Crime", "Drama", "Horror", "Mystery", "Thriller", "UNKNOWN"):
        assert genres_map.get(g) == 1


def test_tmdb_realtime_delta(spark):
    """Kiểm tra tính prev_popularity và popularity_delta theo event_time."""
    snapshots = [
        json.dumps({
            "schema_version": "1.0",
            "event_id": "1" * 64,
            "source": "tmdb",
            "tmdbId": 550,
            "title": "Fight Club",
            "popularity": 100.0,
            "vote_count": 1000,
            "vote_average": 8.4,
            "event_time": "2026-10-08T10:00:00Z",
            "ingest_time": "2026-10-08T10:00:05Z",
        }),
        json.dumps({
            "schema_version": "1.0",
            "event_id": "2" * 64,
            "source": "tmdb",
            "tmdbId": 550,
            "title": "Fight Club",
            "popularity": 125.5,
            "vote_count": 1010,
            "vote_average": 8.4,
            "event_time": "2026-10-08T10:10:00Z",
            "ingest_time": "2026-10-08T10:10:05Z",
        }),
    ]
    raw_df = spark.createDataFrame([(s,) for s in snapshots], ["value"])
    tmdb_df, q_df = compute_tmdb_realtime(raw_df)

    assert q_df.count() == 0
    rows = tmdb_df.collect()
    assert len(rows) == 1
    row = rows[0]
    assert row["tmdbId"] == 550
    assert row["title"] == "Fight Club"
    assert row["popularity"] == 125.5
    assert row["prev_popularity"] == 100.0
    assert row["popularity_delta"] == 25.5
    assert row["doc_id"] == "550"


def test_sample_mode_end_to_end(spark):
    """Đọc 3 file mẫu trong data/test_data/ và xuất 3 file kết quả ra data/test_data/."""
    stats = run_sample_mode(spark, TEST_DATA_DIR, es_url=None)
    assert stats["valid_movie_events"] == 20
    assert stats["movie_realtime_rows"] > 0
    assert stats["genre_realtime_rows"] > 0
    assert stats["tmdb_realtime_rows"] == 20
    assert (TEST_DATA_DIR / "movie_realtime_stats.jsonl").exists()
    assert (TEST_DATA_DIR / "genre_realtime.jsonl").exists()
    assert (TEST_DATA_DIR / "tmdb_realtime.jsonl").exists()


def test_multi_batch_window_accumulation(spark):
    """
    Kiểm tra cộng dồn (accumulate) qua nhiều micro-batch 15s rơi vào cùng cửa sổ 1h:
    - Batch 1: 2 tương tác cho movieId=22 (rating 4.0 và 5.0 -> sum=9.0, avg=4.5)
    - Batch 2 (15s sau): 1 tương tác mới cho movieId=22 trong cùng cửa sổ 1h (rating 3.0)
      -> Sau khi merge_window_stats, tổng lũy kế của cửa sổ 1h phải là:
         interaction_count = 3, rating_count = 3, rating_sum = 12.0, avg_rating = 4.0 (KHÔNG bị ghi đè thành 1).
    """
    state_store = {}

    batch1_events = [
        json.dumps({
            "schema_version": "1.0",
            "event_id": "1" * 64,
            "source": "movielens",
            "userId": 10,
            "movieId": 22,
            "rating": 4.0,
            "event_time": "1996-03-29T18:10:00Z",
            "ingest_time": "2026-10-22T10:00:00Z",
        }),
        json.dumps({
            "schema_version": "1.0",
            "event_id": "2" * 64,
            "source": "movielens",
            "userId": 11,
            "movieId": 22,
            "rating": 5.0,
            "event_time": "1996-03-29T18:20:00Z",
            "ingest_time": "2026-10-22T10:00:05Z",
        }),
    ]
    b1_df, _ = parse_and_validate_movie_events(spark.createDataFrame([(e,) for e in batch1_events], ["value"]))
    b1_rows = [r.asDict() for r in compute_movie_realtime_stats(b1_df, "1h").collect()]
    updated_b1 = merge_window_stats(state_store, b1_rows)
    assert len(updated_b1) == 1
    assert updated_b1[0]["interaction_count"] == 2
    assert updated_b1[0]["rating_sum"] == 9.0
    assert updated_b1[0]["avg_rating"] == 4.5

    batch2_events = [
        json.dumps({
            "schema_version": "1.0",
            "event_id": "3" * 64,
            "source": "movielens",
            "userId": 12,
            "movieId": 22,
            "rating": 3.0,
            "event_time": "1996-03-29T18:45:00Z",
            "ingest_time": "2026-10-22T10:00:20Z",
        }),
    ]
    b2_df, _ = parse_and_validate_movie_events(spark.createDataFrame([(e,) for e in batch2_events], ["value"]))
    b2_rows = [r.asDict() for r in compute_movie_realtime_stats(b2_df, "1h").collect()]
    updated_b2 = merge_window_stats(state_store, b2_rows)

    assert len(updated_b2) == 1
    doc = updated_b2[0]
    assert doc["doc_id"] == "22|1996-03-29T18:00:00Z|1h"
    assert doc["interaction_count"] == 3
    assert doc["rating_count"] == 3
    assert doc["rating_sum"] == 12.0
    assert doc["avg_rating"] == 4.0
def test_bulk_upsert_elasticsearch_uses_spark_streaming_owner(monkeypatch, caplog):
    """Kiểm tra bulk_upsert_elasticsearch khởi tạo ESClient với owner='spark_streaming' và trả về succeeded_count."""
    captured = {}

    class DummySession:
        def __init__(self):
            self.closed = False

        def close(self):
            self.closed = True

    class FakeESClient:
        def __init__(self, owner, base_url, timeout):
            captured["init"] = {"owner": owner, "base_url": base_url, "timeout": timeout}
            self._session = DummySession()
            captured["session"] = self._session

        def bulk_upsert(self, index_name, records, id_field, raise_on_error):
            captured["call"] = {
                "index_name": index_name,
                "records": list(records),
                "id_field": id_field,
                "raise_on_error": raise_on_error,
            }
            return BulkResult(
                index_name=index_name,
                total_sent=2,
                succeeded_count=1,
                failed_count=1,
                errors=[BulkItemError(index_name, "551", 400, "mapper_parsing_exception", "bad field")],
            )

    monkeypatch.setattr(es_sink, "ESClient", FakeESClient)
    records = [
        {"doc_id": "550", "tmdbId": 550, "title": "Fight Club"},
        {"doc_id": "551", "tmdbId": 551, "title": "Bad Doc"},
    ]
    # strict=False: chế độ cũ (chỉ warning). Mặc định strict=True ném lỗi, xem tests/test_live_pass.py (P4.2).
    count = bulk_upsert_elasticsearch("http://127.0.0.1:9200", "tmdb_realtime", records, timeout=15, strict=False)

    assert count == 1
    assert captured["init"] == {
        "owner": "spark_streaming",
        "base_url": "http://127.0.0.1:9200",
        "timeout": 15.0,
    }
    assert captured["call"]["index_name"] == "tmdb_realtime"
    assert captured["call"]["id_field"] == "doc_id"
    assert captured["call"]["raise_on_error"] is False
    assert captured["call"]["records"] == records
    assert captured["session"].closed is True
    assert "lỗi 1/2 bản ghi" in caplog.text


def test_bulk_upsert_elasticsearch_rejects_unauthorized_index():
    """Kiểm tra owner='spark_streaming' bị chặn khi ghi vào index ngoài danh sách cho phép."""
    client = ESClient(
        owner="spark_streaming",
        base_url="http://127.0.0.1:9200",
        username="elastic",
        password="elastic",
    )
    with pytest.raises(PermissionError):
        bulk_upsert_elasticsearch(
            "http://127.0.0.1:9200",
            "analytics_tmdb_signal",
            [{"doc_id": "550", "tmdbId": 550}],
            client=client,
        )


def test_bulk_upsert_elasticsearch_connection_error_returns_zero(monkeypatch, caplog):
    """strict=False: lỗi kết nối mạng/ES trả về 0 và ghi warning (chỉ dùng thử nghiệm, không cho live_pass)."""
    client = ESClient(
        owner="spark_streaming",
        base_url="http://127.0.0.1:9200",
        username="elastic",
        password="elastic",
    )

    def fail_bulk(*args, **kwargs):
        raise requests.ConnectionError("connection refused")

    monkeypatch.setattr(client, "bulk_upsert", fail_bulk)
    count = bulk_upsert_elasticsearch(
        "http://127.0.0.1:9200",
        "tmdb_realtime",
        [{"doc_id": "550", "tmdbId": 550}],
        client=client,
        strict=False,  # chế độ cũ; mặc định strict=True ném lại lỗi mạng (tests/test_live_pass.py)
    )
    assert count == 0
    assert "Không đẩy được dữ liệu lên Elasticsearch" in caplog.text


def test_bulk_upsert_elasticsearch_empty_records_skips_client(monkeypatch):
    """Kiểm tra records rỗng trả về 0 và không khởi tạo ESClient."""
    def fail_init(*args, **kwargs):
        raise AssertionError("ESClient should not be constructed for empty records")

    monkeypatch.setattr(es_sink, "ESClient", fail_init)
    assert bulk_upsert_elasticsearch("http://127.0.0.1:9200", "tmdb_realtime", []) == 0
