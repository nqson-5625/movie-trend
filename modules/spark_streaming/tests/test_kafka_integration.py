"""
test_kafka_integration.py - Kiểm thử tích hợp Spark Structured Streaming với Kafka thật (127.0.0.1:9092).
Tuân thủ DATA_CONTRACT.md Mục 5, 8, 11 & 21.4.
"""
from __future__ import annotations

import os
import socket
import tempfile
from pathlib import Path
import pytest

from pyspark.sql import SparkSession

PROJECT_ROOT = Path(__file__).resolve().parents[3]

from ..src.transforms import (
    compute_genre_realtime,
    compute_movie_realtime_stats,
    compute_tmdb_realtime,
    load_canonical_reference,
    parse_and_validate_movie_events,
)

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")
KAFKA_PACKAGE = os.environ.get(
    "SPARK_KAFKA_PACKAGE",
    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1",
)


def is_kafka_running(host: str = "127.0.0.1", port: int = 9092) -> bool:
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.settimeout(2.0)
            s.connect((host, port))
            return True
    except Exception:
        return False


pytestmark = pytest.mark.skipif(
    not is_kafka_running(),
    reason="Yêu cầu Kafka broker thật đang chạy tại 127.0.0.1:9092 để chạy integration test",
)


@pytest.fixture(scope="module")
def spark():
    from pyspark import SparkContext
    if SparkContext._gateway is not None:
        # JVM đã được test khác khởi động không kèm spark-sql-kafka; Spark không nạp thêm jar vào JVM đang chạy.
        pytest.skip("Chạy test Kafka trong tiến trình riêng: make -C modules/spark_streaming integration")
    session = (
        SparkSession.builder.appName("test-spark-kafka-integration")
        .master("local[2]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.driver.memory", "768m")
        .config("spark.jars.packages", KAFKA_PACKAGE)
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("WARN")
    yield session
    session.stop()


def test_spark_streaming_real_kafka_movie_events(spark):
    """
    Kiểm thử Spark Structured Streaming đọc trực tiếp từ topic 'movie-events' của Kafka thật:
    - Đọc stream với trigger availableNow=True.
    - Validate schema, dedup event_id.
    - Tính toán cửa sổ 10m & 1h theo event_time.
    - Static broadcast join với movie_reference.tsv chuẩn.
    """
    ref_path = PROJECT_ROOT / "data" / "prepared" / "reference" / "movie_reference.tsv"
    if not ref_path.exists():
        ref_path = PROJECT_ROOT / "data" / "test_data" / "movie-reference.sample.tsv"
    ref_df = load_canonical_reference(spark, str(ref_path)).cache()

    kafka_movie_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", "movie-events")
        .option("startingOffsets", "earliest")
        .load()
    )

    batches_data = []

    def batch_processor(batch_df, batch_id):
        if batch_df.isEmpty():
            return
        valid_df, quarantine_df = parse_and_validate_movie_events(batch_df)
        v_count = valid_df.count()
        m_10m = compute_movie_realtime_stats(valid_df, "10m")
        m_1h = compute_movie_realtime_stats(valid_df, "1h")
        g_10m, miss_cnt = compute_genre_realtime(valid_df, ref_df, "10m")

        batches_data.append({
            "batch_id": batch_id,
            "raw_count": batch_df.count(),
            "valid_count": v_count,
            "movie_10m_count": m_10m.count(),
            "movie_1h_count": m_1h.count(),
            "genre_10m_count": g_10m.count(),
            "join_miss_count": miss_cnt,
        })

    with tempfile.TemporaryDirectory() as tmp_ckpt:
        query = (
            kafka_movie_df.writeStream.foreachBatch(batch_processor)
            .option("checkpointLocation", tmp_ckpt)
            .trigger(availableNow=True)
            .start()
        )
        query.awaitTermination(timeout=90)

    assert len(batches_data) > 0, "Không nhận được batch nào từ Kafka topic movie-events"
    first = batches_data[0]
    assert first["valid_count"] > 0, "Không có bản ghi hợp lệ nào được xử lý"
    assert first["movie_10m_count"] > 0, "Số lượng movie windows 10m phải lớn hơn 0"
    assert first["genre_10m_count"] > 0, "Số lượng genre windows 10m phải lớn hơn 0"


def test_spark_streaming_real_kafka_tmdb_snapshots(spark):
    """
    Kiểm thử Spark Structured Streaming đọc trực tiếp từ topic 'tmdb-snapshots' của Kafka thật:
    - Đọc stream với trigger availableNow=True.
    - Parse schema và tính popularity_delta.
    """
    kafka_tmdb_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", "tmdb-snapshots")
        .option("startingOffsets", "earliest")
        .load()
    )

    tmdb_batches = []

    def tmdb_processor(batch_df, batch_id):
        if batch_df.isEmpty():
            return
        tmdb_stats, quarantine_df = compute_tmdb_realtime(batch_df)
        tmdb_batches.append({
            "batch_id": batch_id,
            "count": tmdb_stats.count(),
            "quarantine": quarantine_df.count(),
        })

    with tempfile.TemporaryDirectory() as tmp_ckpt:
        query = (
            kafka_tmdb_df.writeStream.foreachBatch(tmdb_processor)
            .option("checkpointLocation", tmp_ckpt)
            .trigger(availableNow=True)
            .start()
        )
        query.awaitTermination(timeout=60)

    assert len(tmdb_batches) > 0, "Không nhận được batch nào từ Kafka topic tmdb-snapshots"
    assert tmdb_batches[0]["count"] > 0, "Số lượng bản ghi TMDB realtime phải lớn hơn 0"



# ---------------- Phase 2 P4.2/P4.3: restart + replay + Bulk lỗi trên Kafka thật ----------------

def test_movie_state_survives_restart_and_bulk_failure_with_real_kafka(spark, tmp_path):
    """Kafka thật, topic riêng: lô A -> restart -> lô B (có event trùng lô A) -> lô C ghi ES lỗi -> restart.
    Kết quả cuối phải bằng batch Spark trên tập event duy nhất: không giảm, không nhân (live_pass P4.3)."""
    import uuid

    from kafka import KafkaProducer
    from kafka.admin import KafkaAdminClient, NewTopic

    from ..src.streaming_job import ensure_state_matches_checkpoint, make_movie_batch_processor
    from ..src.window_state import MovieWindowStateStore
    from .test_live_pass import BATCHES, FakeES, assert_same_counts, expected

    topic = f"p4-livepass-{uuid.uuid4().hex[:8]}"
    admin = KafkaAdminClient(bootstrap_servers=KAFKA_BOOTSTRAP)
    admin.create_topics([NewTopic(topic, num_partitions=1, replication_factor=1)])
    producer = KafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP)
    ref_path = PROJECT_ROOT / "contracts" / "samples" / "movie-reference.sample.tsv"
    ref_df = load_canonical_reference(spark, str(ref_path)).cache()
    ckpt, state = tmp_path / "ckpt", tmp_path / "state.sqlite3"

    def send(lines):
        for line in lines:
            producer.send(topic, line.encode("utf-8"))
        producer.flush()

    def run(sink):
        store = MovieWindowStateStore(state)
        try:
            ensure_state_matches_checkpoint(store, str(ckpt))
            query = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
                     .option("subscribe", topic).option("startingOffsets", "earliest").load()
                     .writeStream.foreachBatch(make_movie_batch_processor(ref_df, store, sink))
                     .option("checkpointLocation", str(ckpt)).trigger(availableNow=True).start())
            store.bind_query(str(query.id))
            query.awaitTermination(timeout=120)
        finally:
            store.close()

    es = FakeES()
    try:
        send(BATCHES[0])
        run(es)
        before = {k: v["interaction_count"] for k, v in es.docs.items()}
        send(BATCHES[1])
        run(es)  # restart 1
        assert all(es.docs[k]["interaction_count"] >= n for k, n in before.items()), "không giảm sau restart"
        send(BATCHES[2])
        es.fail_on_calls = {es.calls + 1}  # lần ghi movie của micro-batch kế tiếp lỗi
        with pytest.raises(Exception):
            run(es)
        run(es)  # restart 2: Spark chạy lại batch lỗi, state đã có batch đó -> chỉ ghi lại giá trị tuyệt đối
        assert_same_counts(es.docs, expected(spark, ref_df, BATCHES))
    finally:
        producer.close()
        admin.delete_topics([topic])
        admin.close()
