"""Query 7 (Top tăng) và query 8 (Batch vs Realtime) của lane movielens_realtime — P4.5, DATA_CONTRACT_Phase2 mục 8.1.

Query 7 chạy trên analytics_growth tính bằng đúng SQL của job (build_history), nên luôn khớp D4. Query 8 ghép
phía Batch (batch_movie_daily < T) với phía Realtime (rt_movie, window_start >= T, một size). Kết quả không ghi
thành index: contract chỉ bắt materialize sáu analytics family.

    .venv/bin/python -m modules.spark_sql.lanes.movielens_realtime.queries q07 --window-size 10m \\
        --source-complete-through 2018-09-20T12:00:00Z \\
        --movie-index dev_p4_movie_realtime_stats --genre-index dev_p4_genre_realtime \\
        --reference contracts/samples/movie-reference.sample.tsv
    .venv/bin/python -m modules.spark_sql.lanes.movielens_realtime.queries q08 --window-size 1h \\
        --rt-complete-through 2018-09-20T12:00:00Z --movie-index dev_p4_movie_realtime_stats \\
        --batch-daily-index dev_p2_q8_movie_daily_stats --batch-movie-index dev_p2_q8_movie_batch_stats
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from modules.spark_sql.lanes.movielens_realtime.job import (
    DEFAULT_REFERENCE,
    ENTITY_TYPES,
    SOURCE_VIEWS,
    TIMELINE_MODE,
    WINDOW_SECONDS,
    build_history,
    check_sources,
    fmt_utc,
    parse_utc,
    register_reference,
    selected_windows,
)

QUERY_DIR = Path(__file__).resolve().parent / "sql" / "queries"


def _sql(name: str) -> str:
    return (QUERY_DIR / f"{name}.sql").read_text(encoding="utf-8")


def _check_size(window_size: str) -> None:
    if window_size not in WINDOW_SECONDS:
        raise ValueError(f"window_size phải là đúng một trong {sorted(WINDOW_SECONDS)}, nhận {window_size!r}")


def register_history(spark: SparkSession, timeline_mode: str = TIMELINE_MODE) -> DataFrame:
    """Đăng ký view analytics_growth từ rt_movie / rt_genre / movie_reference bằng đúng SQL của job."""
    df = build_history(spark, timeline_mode)
    df.createOrReplaceTempView("analytics_growth")
    return df


def q07_top_growth(spark: SparkSession, window_size: str, window_start: str, entity_type: str = "movie",
                   top_n: int = 10, include_missing_previous: bool = False) -> DataFrame:
    """Top tăng của đúng một (window_size, window_start, entity_type) trên view analytics_growth."""
    _check_size(window_size)
    if entity_type not in ENTITY_TYPES:
        raise ValueError(f"entity_type phải thuộc {ENTITY_TYPES}")
    if top_n < 1:
        raise ValueError("top_n phải >= 1")
    start = parse_utc(window_start)
    if int(start.timestamp()) % WINDOW_SECONDS[window_size]:
        raise ValueError(f"{window_start} không phải đầu một cửa sổ {window_size}")
    return spark.sql(_sql("q07_top_growth"), args={
        "window_size": window_size, "window_start": fmt_utc(start), "entity_type": entity_type, "top_n": top_n,
        "include_missing_previous": include_missing_previous})


def check_query8_inputs(spark: SparkSession, window_size: str) -> str:
    """Hai nguồn Batch phải cùng một run/T; không cửa sổ RT nào cắt ngang T."""
    metadata = {}
    for view in ("batch_movie_daily", "batch_movie"):
        values = spark.sql(f"SELECT DISTINCT batch_run_id, batch_cutoff_time FROM {view}").collect()
        if len(values) != 1 or any(value is None for value in values[0]):
            raise ValueError(f"{view} phải thuộc đúng một Batch run (một batch_run_id, một T); "
                             f"có {len(values)} cặp metadata")
        metadata[view] = (values[0]["batch_run_id"], values[0]["batch_cutoff_time"])
    if metadata["batch_movie_daily"] != metadata["batch_movie"]:
        raise ValueError(f"Hai nguồn Batch khác batch_run_id hoặc T: {metadata}")
    straddle = spark.sql("""
        SELECT COUNT(*) FROM rt_movie r CROSS JOIN (SELECT MAX(batch_cutoff_time) AS t FROM batch_movie_daily) c
        WHERE r.window_size = :window_size AND r.window_start < c.t AND r.window_end > c.t
    """, args={"window_size": window_size}).collect()[0][0]
    if straddle:
        raise ValueError(f"{straddle} cửa sổ {window_size} cắt ngang T: T phải trùng biên cửa sổ")
    return str(metadata["batch_movie_daily"][1])


def q08_batch_vs_realtime(spark: SparkSession, window_size: str, rt_complete_through: str | None = None) -> DataFrame:
    """Batch (< T) + Realtime (window_start >= T, một size, tùy chọn chỉ cửa sổ complete) theo phim."""
    _check_size(window_size)
    check_query8_inputs(spark, window_size)
    bound = fmt_utc(parse_utc(rt_complete_through)) if rt_complete_through else None
    return spark.sql(_sql("q08_batch_vs_realtime"), args={"window_size": window_size, "rt_complete_through": bound})


def main() -> int:
    parser = argparse.ArgumentParser(description="Query 7, 8 của lane movielens_realtime")
    parser.add_argument("query", choices=["q07", "q08"])
    parser.add_argument("--window-size", required=True, choices=sorted(WINDOW_SECONDS))
    parser.add_argument("--movie-index", default=SOURCE_VIEWS["rt_movie"][0])
    parser.add_argument("--genre-index", default=SOURCE_VIEWS["rt_genre"][0])
    parser.add_argument("--reference", type=Path, default=DEFAULT_REFERENCE)
    parser.add_argument("--window-start", help="q07: đầu cửa sổ UTC ...Z; bỏ trống thì dùng W theo mốc complete")
    parser.add_argument("--source-complete-through", help="q07: mốc complete để chọn W khi không có --window-start")
    parser.add_argument("--entity-type", default="movie", choices=ENTITY_TYPES)
    parser.add_argument("--include-missing-previous", action="store_true")
    parser.add_argument("--rt-complete-through", help="q08: chỉ lấy cửa sổ RT window_end <= mốc này")
    parser.add_argument("--batch-daily-index", default="movie_daily_stats")
    parser.add_argument("--batch-movie-index", default="movie_batch_stats")
    parser.add_argument("--limit", type=int, default=10)
    parser.add_argument("--io-mode", default="fixture", choices=["fixture", "distributed"])
    args = parser.parse_args()

    from modules.elasticsearch.common.config.es_client import ESClient
    from modules.spark_sql.common.readers.es_reader import register_temp_view
    from modules.spark_sql.common.runtime.spark_session import create_spark_sql_session

    client = ESClient(owner="p1")  # chỉ đọc; nạp .env trước khi tạo SparkSession
    spark = create_spark_sql_session(app_name=f"p4-movielens-{args.query}")
    try:
        register_temp_view(spark, "rt_movie", index_name=args.movie_index, client=client, mode=args.io_mode)
        if args.query == "q07":
            register_temp_view(spark, "rt_genre", index_name=args.genre_index, client=client, mode=args.io_mode)
            register_reference(spark, args.reference)
            check_sources(spark)
            history = register_history(spark)
            if args.window_start:
                start = args.window_start
            elif args.source_complete_through:
                start = selected_windows(history, fmt_utc(parse_utc(args.source_complete_through)))[args.window_size]
            else:
                parser.error("q07 cần --window-start hoặc --source-complete-through")
            print(f"q07: window_size={args.window_size}, window_start={start}, entity_type={args.entity_type}")
            result = q07_top_growth(spark, args.window_size, start, args.entity_type, args.limit,
                                    args.include_missing_previous)
        else:
            register_temp_view(spark, "batch_movie_daily", index_name=args.batch_daily_index, client=client,
                               mode=args.io_mode)
            register_temp_view(spark, "batch_movie", index_name=args.batch_movie_index, client=client,
                               mode=args.io_mode)
            result = q08_batch_vs_realtime(spark, args.window_size, args.rt_complete_through)
            totals = result.agg(*[F.sum(c).alias(c) for c in (
                "batch_interaction_count", "rt_interaction_count", "combined_interaction_count")]).collect()[0]
            print(f"q08 tổng: {totals.asDict()}")
        result.show(args.limit, truncate=False)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
