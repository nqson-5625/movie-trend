#!/usr/bin/env python3
"""
streaming_job.py - Entrypoint cho Module 05: Spark Structured Streaming (Speed Layer)
Owners: Thắng, Hiếu (P4 Phase 2: state bền vững + Bulk strict cho live_pass)
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional
from urllib.parse import urlparse

CURRENT_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = Path(__file__).resolve().parents[3]
for p in (str(PROJECT_ROOT), str(CURRENT_DIR)):
    if p not in sys.path:
        sys.path.insert(0, p)

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

try:
    from .es_sink import (
        bulk_upsert_elasticsearch,
        write_jsonl_output,
    )
    from .window_state import MovieWindowStateStore, StateMismatchError
    from .transforms import (
        compute_genre_realtime,
        compute_movie_realtime_stats,
        compute_tmdb_realtime,
        load_canonical_reference,
        parse_and_validate_movie_events,
    )
except ImportError:
    from es_sink import (  # type: ignore[no-redef, import-not-found]
        bulk_upsert_elasticsearch,
        write_jsonl_output,
    )
    from window_state import MovieWindowStateStore, StateMismatchError  # type: ignore[no-redef, import-not-found]
    from transforms import (  # type: ignore[no-redef, import-not-found]
        compute_genre_realtime,
        compute_movie_realtime_stats,
        compute_tmdb_realtime,
        load_canonical_reference,
        parse_and_validate_movie_events,
    )

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] (Module05-SparkSpeed) %(message)s",
)
logger = logging.getLogger("SparkSpeedLayer")


def create_spark_session(
    app_name: str = "movie-trend-speed-layer",
    master: str = "local[2]",
) -> SparkSession:
    """Khởi tạo SparkSession tối ưu cho VM 8GB RAM và bắt buộc timezone UTC."""
    
    builder = (
        SparkSession.builder.appName(app_name) # type: ignore[attr-defined]
        .master(master)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.driver.memory", "768m")
        .config("spark.ui.enabled", "false")
    )
    spark_packages = os.environ.get("SPARK_KAFKA_PACKAGE", "")
    if spark_packages:
        builder = builder.config("spark.jars.packages", spark_packages)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def resolve_reference_path(custom_path: str | None = None) -> str:
    """Ưu tiên đường dẫn truyền vào -> data/prepared -> data/test_data."""
    if custom_path:
        return custom_path
    prepared = PROJECT_ROOT / "data" / "prepared" / "reference" / "movie_reference.tsv"
    if prepared.exists():
        return str(prepared)
    sample = PROJECT_ROOT / "data" / "test_data" / "movie-reference.sample.tsv"
    return str(sample)


def run_sample_mode(
    spark: SparkSession,
    test_data_dir: Path,
    es_url: str | None = None,
) -> Dict[str, int]:
    """
    Đọc trực tiếp dữ liệu mẫu tại data/test_data/ và xuất kết quả ra data/test_data/.
    """
    movie_sample_path = str(test_data_dir / "movie-events.sample.jsonl")
    tmdb_sample_path = str(test_data_dir / "tmdb-snapshots.sample.jsonl")
    ref_path = str(test_data_dir / "movie-reference.sample.tsv")

    logger.info(f"Đọc dữ liệu từ: {test_data_dir}")
    ref_df = load_canonical_reference(spark, ref_path)

    raw_movie_df = spark.read.text(movie_sample_path)
    valid_movies, movie_quarantine = parse_and_validate_movie_events(raw_movie_df)

    # Tính cả 2 cửa sổ MVP: 10m và 1h
    movie_10m = compute_movie_realtime_stats(valid_movies, "10m")
    movie_1h = compute_movie_realtime_stats(valid_movies, "1h")
    movie_stats_all = movie_10m.unionByName(movie_1h)

    genre_10m, miss_10m = compute_genre_realtime(valid_movies, ref_df, "10m")
    genre_1h, _ = compute_genre_realtime(valid_movies, ref_df, "1h")
    genre_stats_all = genre_10m.unionByName(genre_1h)

    raw_tmdb_df = spark.read.text(tmdb_sample_path)
    tmdb_stats, tmdb_quarantine = compute_tmdb_realtime(raw_tmdb_df)

    movie_records = [row.asDict() for row in movie_stats_all.collect()]
    genre_records = [row.asDict() for row in genre_stats_all.collect()]
    tmdb_records = [row.asDict() for row in tmdb_stats.collect()]

    write_jsonl_output(test_data_dir / "movie_realtime_stats.jsonl", movie_records)
    write_jsonl_output(test_data_dir / "genre_realtime.jsonl", genre_records)
    write_jsonl_output(test_data_dir / "tmdb_realtime.jsonl", tmdb_records)

    if es_url:
        bulk_upsert_elasticsearch(es_url, "movie_realtime_stats", movie_records)
        bulk_upsert_elasticsearch(es_url, "genre_realtime", genre_records)
        bulk_upsert_elasticsearch(es_url, "tmdb_realtime", tmdb_records)

    stats = {
        "valid_movie_events": valid_movies.count(),
        "movie_quarantine": movie_quarantine.count(),
        "movie_realtime_rows": len(movie_records),
        "genre_realtime_rows": len(genre_records),
        "join_miss_count": miss_10m,
        "tmdb_realtime_rows": len(tmdb_records),
        "tmdb_quarantine": tmdb_quarantine.count(),
    }
    logger.info(f"Hoàn tất chạy sample mode: {stats}")
    return stats


Sink = Callable[[str, List[Dict[str, Any]]], Any]


def make_movie_batch_processor(
    ref_df: DataFrame,
    store: MovieWindowStateStore,
    sink: Sink,
    output_dir: Optional[Path] = None,
    export_jsonl: bool = True,
) -> Callable[[DataFrame, int], None]:
    """foreachBatch cho movie-events với state bền vững (DATA_CONTRACT_Phase2 mục 11.1 bước 1, 2, 5; mục 12).

    Batch mới: dedup event_id với state, tính 10m/1h cho event chưa thấy, gộp vào state trong một transaction, rồi mới
    ghi ES bằng giá trị tuyệt đối. Spark chạy lại batch cuối (lần trước ghi ES lỗi): không cộng lại, chỉ ghi lại các
    document batch đó chạm vào. sink lỗi -> exception -> Spark không commit batch, restart sẽ chạy lại batch đó.
    """

    def process_movie_batch(batch_df: DataFrame, batch_id: int) -> None:
        last = store.last_batch_id
        if batch_id < last:
            raise StateMismatchError(
                f"Spark chạy batch {batch_id} nhưng state đã tới batch {last}: checkpoint và state lệch nhau")
        if batch_id == last:
            touched = store.docs_of_batch(batch_id)
            logger.warning(
                f"[Batch {batch_id}] Chạy lại batch đã có trong state: ghi lại {len(touched['movie'])} movie / "
                f"{len(touched['genre'])} genre windows bằng giá trị tuyệt đối, không cộng lại")
        else:
            valid_df, quarantine_df = parse_and_validate_movie_events(batch_df)
            new_ids = store.unseen(r["event_id"] for r in valid_df.select("event_id").collect())
            rows: Dict[str, List[Dict[str, Any]]] = {"movie": [], "genre": []}
            miss_cnt = 0
            if new_ids:
                ids_df = batch_df.sparkSession.createDataFrame([(i,) for i in new_ids], "event_id string")
                new_df = valid_df.join(F.broadcast(ids_df), on="event_id", how="inner")
                for win_label in ("10m", "1h"):
                    rows["movie"].extend(r.asDict() for r in compute_movie_realtime_stats(new_df, win_label).collect())
                    g_stats, miss_cnt = compute_genre_realtime(new_df, ref_df, win_label)
                    rows["genre"].extend(r.asDict() for r in g_stats.collect())
            touched = store.apply_batch(batch_id, new_ids, rows)
            if output_dir is not None:
                q_rows = [r.asDict() for r in quarantine_df.collect()]
                if q_rows:
                    write_jsonl_output(output_dir / "quarantine" / f"movie_events_batch_{batch_id}.jsonl", q_rows,
                                       strip_doc_id=False)
            logger.info(
                f"[Batch {batch_id}] {len(new_ids)} event mới, cập nhật {len(touched['movie'])} movie / "
                f"{len(touched['genre'])} genre windows (state: {store.stats()}, join_miss={miss_cnt})")
        sink("movie_realtime_stats", touched["movie"])
        sink("genre_realtime", touched["genre"])
        if export_jsonl and output_dir is not None:
            write_jsonl_output(output_dir / "movie_realtime_stats.jsonl", store.all_docs("movie"))
            write_jsonl_output(output_dir / "genre_realtime.jsonl", store.all_docs("genre"))

    return process_movie_batch


def read_checkpoint_query_id(checkpoint_dir: str) -> tuple[bool, Optional[str]]:
    """(checkpoint là đường dẫn local?, query id trong <checkpoint>/metadata nếu đã có)."""
    parsed = urlparse(checkpoint_dir)
    if parsed.scheme not in ("", "file"):
        return False, None
    meta = Path(parsed.path if parsed.scheme else checkpoint_dir) / "metadata"
    if not meta.is_file():
        return True, None
    return True, json.loads(meta.read_text(encoding="utf-8").splitlines()[0])["id"]


def ensure_state_matches_checkpoint(store: MovieWindowStateStore, checkpoint_dir: str) -> None:
    """Trước khi start: state và checkpoint phải cùng một lịch sử, nếu không count sẽ sai mà không ai biết."""
    is_local, query_id = read_checkpoint_query_id(checkpoint_dir)
    if not is_local:
        # Checkpoint ở HDFS còn state ở đĩa của container: pod restart mất state mà checkpoint vẫn còn -> count giảm.
        raise StateMismatchError(
            f"Checkpoint {checkpoint_dir} không phải đường dẫn local: phải để checkpoint movie_events và --state-dir "
            "trên cùng một volume bền vững (vd. PVC) để kiểm được state khớp checkpoint")
    if query_id is None:
        if store.has_state():
            raise StateMismatchError(
                f"Checkpoint {checkpoint_dir} trống nhưng state {store.path} đã tới batch {store.last_batch_id}")
        return
    commits = Path(urlparse(checkpoint_dir).path or checkpoint_dir) / "commits"
    if store.query_id is None and not store.has_state() and commits.is_dir() and any(commits.iterdir()):
        raise StateMismatchError(
            f"Checkpoint {checkpoint_dir} đã có batch commit nhưng state {store.path} trống (state bị mất). "
            "Không chạy tiếp vì các cửa sổ sẽ bị ghi đè bằng số nhỏ hơn.")
    store.bind_query(query_id)


def run_kafka_streaming_mode(
    spark: SparkSession,
    kafka_bootstrap: str,
    ref_path: str,
    checkpoint_root: str,
    es_url: str,
    output_dir: Path,
    state_dir: Optional[Path] = None,
) -> None:
    """
    Chạy Spark Structured Streaming đọc từ Kafka topics: movie-events và tmdb-snapshots.
    """
    logger.info(f"Nạp canonical reference từ: {ref_path}")
    ref_df = load_canonical_reference(spark, ref_path).cache()

    # Nhánh movie: state bền vững (SQLite) thay cho dict/set trong RAM, gắn với checkpoint movie_events.
    movie_ckpt = f"{checkpoint_root.rstrip('/')}/movie_events"
    store = MovieWindowStateStore((state_dir or output_dir / "state") / "movie_window_state.sqlite3")
    ensure_state_matches_checkpoint(store, movie_ckpt)
    logger.info(f"State movie-events: {store.path} {store.stats()}")
    # Nhánh TMDB (P5) vẫn giữ state trong RAM như trước.
    tmdb_prev_state: Dict[int, Dict[str, Any]] = {}
    tmdb_doc_state: Dict[int, Dict[str, Any]] = {}

    # 1. Đọc stream movie-events từ Kafka
    kafka_movie_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap)
        .option("subscribe", "movie-events")
        .option("startingOffsets", "earliest")
        .load()
    )

    process_movie_batch = make_movie_batch_processor(
        ref_df, store, lambda index, docs: bulk_upsert_elasticsearch(es_url, index, docs), output_dir)

    movie_query = (
        kafka_movie_df.writeStream.foreachBatch(process_movie_batch)
        .option("checkpointLocation", movie_ckpt)
        .trigger(processingTime="15 seconds")
        .start()
    )
    store.bind_query(str(movie_query.id))

    # 2. Đọc stream tmdb-snapshots từ Kafka
    kafka_tmdb_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap)
        .option("subscribe", "tmdb-snapshots")
        .option("startingOffsets", "earliest")
        .load()
    )

    def process_tmdb_batch(batch_df: DataFrame, batch_id: int) -> None:
        if batch_df.isEmpty():  # type: ignore[operator]
            return
        tmdb_stats, quarantine_df = compute_tmdb_realtime(batch_df)
        raw_rows = [r.asDict() for r in tmdb_stats.collect()]
        upserts = []

        for row in raw_rows:
            tid = int(row["tmdbId"])
            prev = tmdb_prev_state.get(tid)
            if prev is not None:
                # Bỏ qua nếu bản ghi đến muộn có event_time cũ hơn trạng thái đã lưu
                if row["event_time"] < prev["event_time"]:
                    continue
                if row["prev_popularity"] is None and row["event_time"] > prev["event_time"]:
                    row["prev_popularity"] = prev["popularity"]
                    row["popularity_delta"] = round(row["popularity"] - prev["popularity"], 4)

            tmdb_prev_state[tid] = {
                "event_time": row["event_time"],
                "popularity": row["popularity"],
            }
            tmdb_doc_state[tid] = dict(row)
            upserts.append(row)

        if upserts:
            write_jsonl_output(output_dir / "tmdb_realtime.jsonl", tmdb_doc_state.values())
            bulk_upsert_elasticsearch(es_url, "tmdb_realtime", upserts)
        logger.info(f"[TMDB Batch {batch_id}] Upserted {len(upserts)} tmdb_realtime records")

    tmdb_query = (
        kafka_tmdb_df.writeStream.foreachBatch(process_tmdb_batch)
        .option("checkpointLocation", f"{checkpoint_root.rstrip('/')}/tmdb_snapshots")
        .trigger(processingTime="30 seconds")
        .start()
    )

    logger.info("Spark Structured Streaming đang chạy cho cả 2 nhánh movie-events và tmdb-snapshots (nhấn Ctrl+C để dừng)...")
    try:
        spark.streams.awaitAnyTermination()
    except (KeyboardInterrupt, Exception) as exc:
        logger.info("Đã nhận tín hiệu dừng Streaming Query.")
        try:
            movie_query.stop()
            tmdb_query.stop()
        except Exception:
            pass


def load_env_file() -> None:
    """Tự động nạp file .env tại thư mục gốc movie-trend/.env để đồng bộ với Module 01, 02, 03."""
    env_path = PROJECT_ROOT / ".env"
    if env_path.exists():
        for line in env_path.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                os.environ.setdefault(k.strip(), v.strip().strip("'\""))


def main() -> None:
    load_env_file()
    parser = argparse.ArgumentParser(description="Module 05 - Spark Structured Streaming Speed Layer")
    parser.add_argument("--mode", choices=["sample", "kafka"], default="sample")
    parser.add_argument(
        "--kafka-bootstrap",
        default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"),
    )
    parser.add_argument("--ref-path", default=os.environ.get("MOVIE_REFERENCE_PATH", None))
    parser.add_argument(
        "--checkpoint-root",
        default=os.environ.get("SPARK_CHECKPOINT_ROOT", str(PROJECT_ROOT / "data" / "test_data" / "ckpt")),
    )
    parser.add_argument("--es-url", default=os.environ.get("ES_HTTP_URL", "http://127.0.0.1:9200"))
    parser.add_argument("--output-dir", default=str(PROJECT_ROOT / "data" / "test_data"))
    parser.add_argument(
        "--state-dir",
        default=os.environ.get("SPARK_STATE_DIR", str(PROJECT_ROOT / "data" / "local" / "spark_streaming" / "state")),
        help="thư mục state bền vững của nhánh movie-events (phải đi cùng checkpoint, không xóa riêng)",
    )
    args = parser.parse_args()

    spark = create_spark_session()
    import signal
    try:
        signal.signal(signal.SIGINT, signal.default_int_handler)
    except Exception:
        pass

    try:
        if args.mode == "sample":
            run_sample_mode(spark, Path(args.output_dir), es_url=None)
        else:
            ref_path = resolve_reference_path(args.ref_path)
            run_kafka_streaming_mode(
                spark=spark,
                kafka_bootstrap=args.kafka_bootstrap,
                ref_path=ref_path,
                checkpoint_root=args.checkpoint_root,
                es_url=args.es_url,
                output_dir=Path(args.output_dir),
                state_dir=Path(args.state_dir),
            )
    except KeyboardInterrupt:
        logger.info("Đã dừng tiến trình Spark Streaming an toàn theo yêu cầu người dùng (Ctrl+C).")
    finally:
        try:
            spark.stop()
        except Exception:
            pass


if __name__ == "__main__":
    main()