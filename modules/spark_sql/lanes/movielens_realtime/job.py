"""Build analytics_growth (lịch sử) và analytics_growth_current (current snapshot) của D4 — P4.4, P4.6.

Luồng một lần chạy (DATA_CONTRACT_Phase2 mục 6.2, 11.1 bước 3-6; runbook: docs/phase2/lanes/movielens_realtime/RUNBOOK.md):
  1. Đọc rt_movie / rt_genre (source Spark Streaming) + reference title, kiểm tra source (size, align, khóa, tổng
     hai size bằng nhau). Sai ở đâu thì dừng, không ghi gì.
  2. SQL sql/analytics_growth.sql: một dòng mỗi source window, previous đúng window_start - window_size.
  3. Chỉ upsert history có window_end <= source_complete_through theo full key vào analytics_growth
     (hoặc dev_p4_analytics_growth), rồi đọc lại ES: số document
     của generation này (analytics_run_id) và các tổng phải khớp Spark.
  4. SQL sql/analytics_growth_current.sql trên CHÍNH generation đó (đã ghim): W_s theo source_complete_through.
  5. READY check: đủ hai size, đủ movie + genre, đúng W_s, không window chưa complete, khóa không trùng, business
     field khớp history. Một lỗi bất kỳ -> không tạo physical current, không có READY report.
  6. Ghi physical analytics_growth_current-v<snapshot_version> (tên mới, không tái sử dụng), đọc lại ES, rồi ghi
     READY report cho publisher dùng chung. Job KHÔNG đổi alias: P5 chạy versioned_publisher sau READY.

    .venv/bin/python -m modules.spark_sql.lanes.movielens_realtime.job \\
        --source-complete-through 2018-09-20T12:00:00Z --complete-basis fixture_declared_watermark \\
        --movie-index dev_p4_movie_realtime_stats --genre-index dev_p4_genre_realtime \\
        --reference contracts/samples/movie-reference.sample.tsv --target-prefix dev_p4_ --dry-run
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import math
import os
import sys
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

PROJECT_ROOT = Path(__file__).resolve().parents[4]
SQL_DIR = Path(__file__).resolve().parent / "sql"
REPORTS_DIR = PROJECT_ROOT / "data/local/phase2/es_reports"
DEFAULT_REFERENCE = PROJECT_ROOT / "data/prepared/reference/movie_reference.tsv"

HISTORY_FAMILY = "analytics_growth"
CURRENT_FAMILY = "analytics_growth_current"
WINDOW_SECONDS = {"10m": 600, "1h": 3600}
ENTITY_TYPES = ("movie", "genre")
# temp view -> (canonical source alias, cột entity)
SOURCE_VIEWS = {"rt_movie": ("movie_realtime_stats", "movieId"), "rt_genre": ("genre_realtime", "genre")}
TIMELINE_MODE = "replay_history"
# Mốc complete phải có nguồn gốc rõ ràng (contract 6.2 bước 1); không dùng updated_at hay giờ máy.
COMPLETE_BASES = ("replay_eof", "watermark", "fixture_declared_watermark")
BUSINESS_FIELDS = ("window_start", "window_end", "window_size", "entity_type", "entity_key", "entity_name",
                   "movieId", "genre",
                   "title", "title_source", "current_window_count", "previous_window_count",
                   "previous_window_present", "trending_score", "rating_count", "rating_sum", "avg_rating",
                   "updated_at", "timeline_mode")
SNAPSHOT_FIELDS = ("snapshot_version", "selected_window_start", "source_complete_through", "history_analytics_run_id")
COMMON_FIELDS = ("schema_version", "analytics_run_id", "published_at")
SUM_FIELDS = ("current_window_count", "rating_count", "rating_sum")
REFERENCE_SCHEMA = T.StructType([
    T.StructField("movieId", T.IntegerType(), False),
    T.StructField("title", T.StringType(), True),
    T.StructField("ref_version", T.StringType(), False),
])
TS_FORMAT = "%Y-%m-%dT%H:%M:%SZ"


def parse_utc(text: str) -> datetime:
    """Chỉ nhận dạng YYYY-MM-DDTHH:MM:SSZ để mốc trong report/marker không mơ hồ múi giờ."""
    return datetime.strptime(text, TS_FORMAT).replace(tzinfo=timezone.utc)


def fmt_utc(value: datetime) -> str:
    return value.astimezone(timezone.utc).strftime(TS_FORMAT)


def utc_now() -> str:
    return datetime.now(timezone.utc).strftime(TS_FORMAT)


def version_tag(now: datetime | None = None) -> str:
    """snapshot_version mặc định: giờ UTC tới mili giây, chữ thường, sắp xếp được (giống lane TMDB)."""
    dt = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    return f"{dt.strftime('%Y%m%dt%H%M%S')}{dt.microsecond // 1000:03d}z"


# ---------------- input ----------------

def load_reference_rows(path: Path) -> list[tuple[int, str | None, str]]:
    """Reference TSV của Module 01 (movieId, title, ..., ref_version). Title rỗng -> NULL; movieId không được trùng."""
    with Path(path).open(encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(fh, delimiter="\t")
        missing = {"movieId", "title", "ref_version"} - set(reader.fieldnames or [])
        if missing:
            raise ValueError(f"{path}: reference thiếu cột {sorted(missing)}")
        rows, seen = [], set()
        for raw in reader:
            movie_id = int(raw["movieId"])
            if movie_id in seen:
                raise ValueError(f"{path}: movieId {movie_id} lặp lại, join title sẽ nhân đôi window")
            if not (raw["ref_version"] or "").strip():
                raise ValueError(f"{path}: movieId {movie_id} thiếu ref_version, không truy vết được title_source")
            seen.add(movie_id)
            rows.append((movie_id, (raw["title"] or "").strip() or None, raw["ref_version"].strip()))
    if not rows:
        raise ValueError(f"{path}: reference rỗng")
    return rows


def register_reference(spark: SparkSession, path: Path) -> int:
    rows = load_reference_rows(path)
    spark.createDataFrame(rows, schema=REFERENCE_SCHEMA).createOrReplaceTempView("movie_reference")
    return len(rows)


def check_sources(spark: SparkSession) -> dict[str, dict[str, dict[str, float]]]:
    """Kiểm rt_movie / rt_genre trước khi tính (P4.1/P4.2). Trả tổng theo view/size để ghi vào report.

    - window_size chỉ 10m/1h, cửa sổ align UTC và dài đúng size, nửa mở [start, end);
    - không trùng grain (entity, window_start, window_size); count >= 1, interaction_count = rating_count;
    - avg_rating = round(rating_sum / rating_count, 4) như Spark Streaming;
    - mỗi view có đủ hai size và hai size cộng ra cùng số rating / rating_sum (contract mục 2).
    """
    errors, summary = [], {}
    sizes_sql = ", ".join(f"('{s}', {sec})" for s, sec in WINDOW_SECONDS.items())
    for view, (_alias, key) in SOURCE_VIEWS.items():
        bad = spark.sql(f"""
            WITH s AS (SELECT * FROM VALUES {sizes_sql} AS t(window_size, size_seconds))
            SELECT
              SUM(CASE WHEN s.window_size IS NULL THEN 1 ELSE 0 END) AS unknown_size,
              SUM(CASE WHEN s.window_size IS NOT NULL AND (
                    unix_timestamp(v.window_start) % s.size_seconds != 0
                    OR unix_timestamp(v.window_end) - unix_timestamp(v.window_start) != s.size_seconds)
                  THEN 1 ELSE 0 END) AS misaligned,
              SUM(CASE WHEN v.interaction_count < 1 OR v.interaction_count != v.rating_count THEN 1 ELSE 0 END)
                AS bad_count,
              SUM(CASE WHEN abs(v.avg_rating - round(v.rating_sum / v.rating_count, 4)) > 1e-9 THEN 1 ELSE 0 END)
                AS bad_avg
            FROM {view} v LEFT JOIN s ON s.window_size = v.window_size
        """).collect()[0].asDict()
        for name, n in bad.items():
            if n:
                errors.append(f"{view}: {n} dòng lỗi {name}")
        dup = spark.sql(f"SELECT 1 FROM {view} GROUP BY {key}, window_start, window_size HAVING COUNT(*) > 1").count()
        if dup:
            errors.append(f"{view}: {dup} grain ({key}, window_start, window_size) bị trùng")
        totals = {r["window_size"]: {"rows": r["rows"], "interaction_count": r["n"], "rating_sum": r["s"]}
                  for r in spark.sql(f"""SELECT window_size, COUNT(*) AS rows, SUM(interaction_count) AS n,
                                         SUM(rating_sum) AS s FROM {view} GROUP BY window_size""").collect()}
        summary[view] = totals
        if set(totals) != set(WINDOW_SECONDS):
            errors.append(f"{view}: có size {sorted(totals)}, cần đủ {sorted(WINDOW_SECONDS)}")
        elif totals["10m"]["interaction_count"] != totals["1h"]["interaction_count"] or not math.isclose(
                totals["10m"]["rating_sum"], totals["1h"]["rating_sum"], rel_tol=1e-9):
            errors.append(f"{view}: tổng 10m {totals['10m']} khác 1h {totals['1h']} (thiếu window ở một size)")
    if errors:
        raise ValueError("Source MovieLens realtime không hợp lệ: " + "; ".join(errors))
    return summary


# ---------------- build ----------------

def _sql(name: str) -> str:
    return (SQL_DIR / f"{name}.sql").read_text(encoding="utf-8")


def with_common_columns(df: DataFrame, schema_version: str, analytics_run_id: str, published_at: str) -> DataFrame:
    """Metadata bắt buộc của mọi analytics document (contract mục 6), giống runner dùng chung."""
    return (df.withColumn("schema_version", F.lit(schema_version))
              .withColumn("analytics_run_id", F.lit(analytics_run_id))
              .withColumn("published_at", F.to_timestamp(F.lit(published_at))))


def build_history(spark: SparkSession, timeline_mode: str = TIMELINE_MODE) -> DataFrame:
    """analytics_growth (chưa có metadata chung) từ view rt_movie, rt_genre, movie_reference đã đăng ký."""
    return spark.sql(_sql(HISTORY_FAMILY), args={"timeline_mode": timeline_mode})


def collect_utc(df: DataFrame) -> list[dict]:
    """collect() với timestamp đã format thành chuỗi UTC ngay trong JVM.

    collect() thường trả datetime naive theo múi giờ của máy chạy Python (không theo session UTC), nên so sánh
    hoặc băm trên đó sẽ lệch +07:00 trên máy ở VN.
    """
    for field in df.schema.fields:
        if isinstance(field.dataType, T.TimestampType):
            df = df.withColumn(field.name, F.date_format(F.col(field.name), "yyyy-MM-dd'T'HH:mm:ss'Z'"))
    return [r.asDict() for r in df.collect()]


def selected_windows(history: DataFrame, complete_through: str) -> dict[str, str]:
    """W_s của từng size (contract 6.2 bước 1). Size nào chưa có cửa sổ complete -> lỗi, không build nửa bộ."""
    found = {r["window_size"]: r["w"] for r in collect_utc(
        history.filter(F.col("window_end") <= F.to_timestamp(F.lit(complete_through)))
               .groupBy("window_size").agg(F.max("window_start").alias("w")))}
    missing = sorted(set(WINDOW_SECONDS) - set(found))
    if missing:
        raise ValueError(f"Chưa có cửa sổ complete nào (window_end <= {complete_through}) cho size {missing}")
    return found


def build_current(spark: SparkSession, history: DataFrame, complete_through: str, snapshot_version: str) -> DataFrame:
    """Current snapshot từ MỘT history generation đã ghim (history phải mang đúng một analytics_run_id)."""
    runs = [r[0] for r in history.select("analytics_run_id").distinct().collect()]
    if len(runs) != 1:
        raise ValueError(f"growth_history phải là đúng một generation, có analytics_run_id {sorted(map(str, runs))}")
    parse_utc(complete_through)
    history.createOrReplaceTempView("growth_history")
    return spark.sql(_sql(CURRENT_FAMILY), args={"source_complete_through": complete_through,
                                                 "snapshot_version": snapshot_version})


# ---------------- READY check ----------------

def current_errors(current: list[dict], history_at_w: dict[str, list[dict]], selected: dict[str, str],
                   complete_through: str, snapshot_version: str, history_run_id: str) -> list[str]:
    """READY check của current snapshot (contract 6.2 bước 3-4, mục 12). Rỗng = hợp lệ.

    current: các dòng current (dict, timestamp dạng chuỗi UTC); history_at_w: size -> dòng history tại W_s.
    """
    errors = []
    keys = [(r["window_size"], r["entity_type"], r["entity_key"]) for r in current]
    if len(keys) != len(set(keys)):
        errors.append("trùng khóa physical _id (window_size, entity_type, entity_key)")
    unknown = sorted({r["window_size"] for r in current} - set(WINDOW_SECONDS))
    if unknown:
        errors.append(f"size không hợp lệ {unknown}")
    for size in WINDOW_SECONDS:
        rows = [r for r in current if r["window_size"] == size]
        if not rows:
            errors.append(f"thiếu size {size}")
            continue
        starts = {r["window_start"] for r in rows}
        if starts != {selected[size]}:
            errors.append(f"{size}: window_start {sorted(starts)} khác W={selected[size]}")
        if {r["entity_type"] for r in rows} != set(ENTITY_TYPES):
            errors.append(f"{size}: thiếu một entity type (có {sorted({r['entity_type'] for r in rows})})")
        expected = {(h["entity_type"], h["entity_key"]): h for h in history_at_w.get(size, [])}
        got = {(r["entity_type"], r["entity_key"]): r for r in rows}
        if set(got) != set(expected):
            errors.append(f"{size}: tập entity khác history tại W (thiếu {len(set(expected) - set(got))}, "
                          f"thừa {len(set(got) - set(expected))})")
        drift = [k for k, r in got.items() if k in expected and any(r[f] != expected[k][f] for f in BUSINESS_FIELDS)]
        if drift:
            errors.append(f"{size}: {len(drift)} dòng có business field lệch history, vd. {drift[0]}")
    for r in current:
        if (r["snapshot_version"], r["source_complete_through"], r["history_analytics_run_id"]) != (
                snapshot_version, complete_through, history_run_id):
            errors.append("metadata snapshot không đồng nhất")
            break
    if any(r["selected_window_start"] != r["window_start"] for r in current):
        errors.append("selected_window_start khác window_start")
    if any(r["window_end"] > complete_through for r in current):
        errors.append("có cửa sổ chưa complete (window_end > source_complete_through)")
    return errors


def history_at_windows(history: DataFrame, selected: dict[str, str]) -> dict[str, list[dict]]:
    """size -> mọi dòng history (business fields) tại đúng W_s của size đó."""
    cond = None
    for size, w in selected.items():
        c = (F.col("window_size") == size) & (F.col("window_start") == F.to_timestamp(F.lit(w)))
        cond = c if cond is None else cond | c
    at_w: dict[str, list[dict]] = defaultdict(list)
    for h in collect_utc(history.filter(cond).select(*BUSINESS_FIELDS)):
        at_w[h["window_size"]].append(h)
    return dict(at_w)


def check_current(current: DataFrame, history: DataFrame, complete_through: str,
                  snapshot_version: str) -> tuple[list[dict], dict[str, str], str]:
    """Chạy READY check trên DataFrame; lỗi -> ValueError. Trả (dòng current, W_s, history_analytics_run_id)."""
    selected = selected_windows(history, complete_through)
    history_run_id = str(history.select("analytics_run_id").first()[0])
    at_w = history_at_windows(history, selected)
    rows = collect_utc(current)
    errors = current_errors(rows, at_w, selected, complete_through, snapshot_version, history_run_id)
    if errors:
        raise ValueError(f"Current snapshot {snapshot_version} không READY: " + "; ".join(errors))
    return rows, selected, history_run_id


def ready_marker(rows: list[dict], selected: dict[str, str]) -> dict[str, Any]:
    """Count/hash theo size và entity type + previous coverage (contract 6.2 bước 4)."""
    out: dict[str, Any] = {}
    for size in WINDOW_SECONDS:
        per_entity = {}
        for entity in ENTITY_TYPES:
            part = sorted((r for r in rows if r["window_size"] == size and r["entity_type"] == entity),
                          key=lambda r: r["entity_key"])
            digest = hashlib.sha256("".join(
                f"{r['entity_key']}\t{r['current_window_count']}\t{r['previous_window_count']}\t{r['trending_score']}\n"
                for r in part).encode("utf-8")).hexdigest()
            present = sum(1 for r in part if r["previous_window_present"])
            per_entity[entity] = {"row_count": len(part), "interaction_count": sum(r["current_window_count"] for r in part),
                                  "sha256": digest, "previous_present": present, "previous_missing": len(part) - present}
        out[size] = {"selected_window_start": selected[size], "entities": per_entity}
    return out


# ---------------- ES ----------------

def verify_written(df: DataFrame, target: str, client: Any, analytics_run_id: str) -> dict[str, float]:
    """Đọc lại ES các document của đúng analytics_run_id này, so số dòng và tổng với chính DataFrame vừa ghi."""
    spark_row = df.agg(F.count("*").alias("row_count"), *[F.sum(c).alias(c) for c in SUM_FIELDS]).collect()[0]
    client.refresh(target)
    resp = client.search(target, {"size": 0, "track_total_hits": True,
                                  "query": {"term": {"analytics_run_id": analytics_run_id}},
                                  "aggs": {c: {"sum": {"field": c}} for c in SUM_FIELDS}})
    es = {"row_count": resp["hits"]["total"]["value"], **{c: resp["aggregations"][c]["value"] for c in SUM_FIELDS}}
    bad = [f"{k}: ES={es[k]} Spark={spark_row[k]}" for k in es
           if not math.isclose(float(es[k]), float(spark_row[k] or 0), rel_tol=1e-9)]
    if bad:
        raise RuntimeError(f"{target}: dữ liệu trên ES khác Spark ({'; '.join(bad)})")
    return es


def verify_current_windows(client: Any, target: str, selected: dict[str, str]) -> None:
    """Physical current trên ES chỉ được có đúng một window_start cho mỗi size, bằng W_s."""
    resp = client.search(target, {"size": 0, "aggs": {"sizes": {"terms": {"field": "window_size", "size": 10}, "aggs": {
        "starts": {"terms": {"field": "window_start", "size": 2, "format": "yyyy-MM-dd'T'HH:mm:ss'Z'"}}}}}})
    found = {b["key"]: [s["key_as_string"] for s in b["starts"]["buckets"]]
             for b in resp["aggregations"]["sizes"]["buckets"]}
    if found != {size: [w] for size, w in selected.items()}:
        raise RuntimeError(f"{target}: window trên ES {found} khác W đã chọn {selected}")


def write_family(df: DataFrame, family: str, target: str, client: Any, io_mode: str) -> None:
    from modules.elasticsearch.lanes.movielens_realtime.load_fixtures import check_template
    from modules.spark_sql.common.writers.analytics_writer import (
        ANALYTICS_KEY_COLUMNS, validate_analytics_dataframe, validate_physical_target, write_analytics_df,
        write_analytics_df_distributed)
    validate_analytics_dataframe(df, family)
    target = validate_physical_target(target, family)
    check_template(client, target, set(df.columns))
    if io_mode == "distributed":
        write_analytics_df_distributed(df, target, family)
    else:
        write_analytics_df(df, target, ANALYTICS_KEY_COLUMNS[family], owner="p4", client=client,
                           analytics_family=family)


def build_ready_report(*, alias_name: str, physical_index: str, version: str, analytics_run_id: str,
                       schema_version: str, rows: list[dict], selected: dict[str, str], complete_through: str,
                       complete_basis: str, published_at: str, history: dict, sources: dict,
                       reference: str) -> dict[str, Any]:
    """READY report: trường của VersionedReadyReport (publisher dùng chung đọc) + marker P4 (contract 6.2 bước 4)."""
    if complete_basis not in COMPLETE_BASES:
        raise ValueError(f"complete_basis phải thuộc {COMPLETE_BASES}")
    return {
        "alias_name": alias_name, "physical_index": physical_index, "version": version,
        "analytics_run_id": analytics_run_id, "schema_version": schema_version, "row_count": len(rows),
        "bulk_error_count": 0, "duplicate_key_count": 0, "completed_at": utc_now(), "status": "READY",
        "required_mapping_fields": [*COMMON_FIELDS, *SNAPSHOT_FIELDS],
        "owner": "p4", "snapshot_version": version, "source_complete_through": complete_through,
        "complete_basis": complete_basis, "published_at": published_at, "history": history,
        "sources": sources, "reference": reference, "windows": ready_marker(rows, selected),
    }


def write_json(path: Path, payload: dict) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.tmp.{os.getpid()}")
    tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    os.replace(tmp, path)
    return path


# ---------------- CLI ----------------

def run_pipeline(*, spark: SparkSession, client: Any, movie_index: str, genre_index: str, reference: Path,
                 complete_through: str, complete_basis: str, version: str, target_prefix: str = "",
                 timeline_mode: str = TIMELINE_MODE, io_mode: str = "fixture", history_only: bool = False,
                 dry_run: bool = False, report_dir: Path = REPORTS_DIR,
                 source_snapshot: str | None = None) -> dict[str, Any]:
    """Một lần build history + current (xem docstring module). Trả tóm tắt; lỗi -> exception, không có READY report.

    Lỗi sau khi đã tạo physical current (Bulk item lỗi, đọc lại ES lệch) -> ghi report status REJECTED cho version
    đó (contract 6.2 bước 6): publisher chỉ nhận READY, và version đã dùng không bao giờ được ghi lại.
    """
    from modules.elasticsearch.common.config.es_client import load_runtime_config
    from modules.spark_sql.common.readers.es_reader import register_temp_view

    if complete_basis not in COMPLETE_BASES:
        raise ValueError(f"complete_basis phải thuộc {COMPLETE_BASES}")
    if not target_prefix and (movie_index.startswith("dev_") or genre_index.startswith("dev_")):
        raise ValueError("Source dev_* chỉ được build với --target-prefix dev_p4_, không tạo READY canonical")
    complete_through = fmt_utc(parse_utc(complete_through))
    version = version.lower()
    history_run_id, current_run_id = f"growth-history-{version}", f"growth-current-{version}"
    history_target = f"{target_prefix}{HISTORY_FAMILY}"
    current_alias = f"{target_prefix}{CURRENT_FAMILY}"
    current_target = f"{current_alias}-v{version}"
    schema_version = str(load_runtime_config()["schema_version"])
    prefix = "dev_" if target_prefix else ""
    summary: dict[str, Any] = {"status": "DRY_RUN" if dry_run else "HISTORY_ONLY" if history_only else "READY",
                               "version": version, "history_index": history_target,
                               "history_analytics_run_id": history_run_id}

    if not dry_run and not history_only and client.index_exists(current_target):
        raise ValueError(f"{current_target} đã tồn tại; snapshot_version không được tái sử dụng")
    for view, index in (("rt_movie", movie_index), ("rt_genre", genre_index)):
        register_temp_view(spark, view, index_name=index, client=client, mode=io_mode)
    ref_rows = register_reference(spark, reference)
    sources = check_sources(spark)
    history_published_at = utc_now()
    # Only complete source windows have stable business keys and values. Build
    # previous counts from the full source, then persist the stable slice.
    history = (with_common_columns(build_history(spark, timeline_mode), schema_version, history_run_id,
                                   history_published_at)
               .filter(F.col("window_end") <= F.to_timestamp(F.lit(complete_through))).cache())
    history_rows = history.count()
    summary["history_rows"] = history_rows
    print(f"[OK] source hợp lệ {json.dumps(sources)}; history {history_rows} dòng, reference {ref_rows} phim")

    rows = selected = None
    current_published_at = None
    if not history_only:
        current_published_at = utc_now()
        current = with_common_columns(build_current(spark, history, complete_through, version), schema_version,
                                      current_run_id, current_published_at).cache()
        rows, selected, _ = check_current(current, history, complete_through, version)
        summary.update(current_rows=len(rows), selected=selected)
        print(f"[OK] current {version}: {len(rows)} dòng, W={selected}, READY check pass")
    if dry_run:
        return summary

    write_family(history, HISTORY_FAMILY, history_target, client, io_mode)
    verify_written(history, history_target, client, history_run_id)
    print(f"[OK] {history_target}: upsert {history_rows} document của {history_run_id}, tổng khớp Spark")
    if history_only:
        return summary

    client.create_index(current_target, require_absent=True)
    try:
        write_family(current, CURRENT_FAMILY, current_target, client, io_mode)
        es = verify_written(current, current_target, client, current_run_id)
        if client.count(current_target) != len(rows):
            raise RuntimeError(f"{current_target}: có document ngoài snapshot {version}")
        verify_current_windows(client, current_target, selected)
    except Exception as exc:
        rejected = write_json(report_dir / f"{prefix}p4_growth_current_rejected_{version}.json", {
            "alias_name": current_alias, "physical_index": current_target, "version": version,
            "analytics_run_id": current_run_id, "status": "REJECTED", "error": str(exc), "rejected_at": utc_now()})
        print(f"[REJECTED] {current_target}: {exc}; report {rejected}", file=sys.stderr)
        raise
    print(f"[OK] {current_target}: {int(es['row_count'])} document, đúng một W mỗi size")

    report = write_json(report_dir / f"{prefix}p4_growth_current_ready_{version}.json", build_ready_report(
        alias_name=current_alias, physical_index=current_target, version=version, analytics_run_id=current_run_id,
        schema_version=schema_version, rows=rows, selected=selected, complete_through=complete_through,
        complete_basis=complete_basis, published_at=current_published_at,
        history={"index": history_target, "analytics_run_id": history_run_id,
                 "published_at": history_published_at, "row_count": history_rows},
        sources={"rt_movie": movie_index, "rt_genre": genre_index, "snapshot_id": source_snapshot,
                 "summary": sources},
        reference=str(reference)))
    summary.update(physical_index=current_target, ready_report=str(report))
    print(f"[OK] READY report: {report}")
    return summary


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Build analytics_growth + analytics_growth_current (P4)")
    parser.add_argument("--source-report", type=Path,
                        help="báo cáo p4_source_<snapshot>.json của source_snapshot load: lấy index nguồn, "
                             "source_complete_through và complete_basis từ đó")
    parser.add_argument("--source-complete-through",
                        help="mốc event-time UTC YYYY-MM-DDTHH:MM:SSZ đã chứng minh source complete (EOF/watermark)")
    parser.add_argument("--complete-basis", choices=COMPLETE_BASES, help="nguồn gốc của mốc complete")
    parser.add_argument("--movie-index")
    parser.add_argument("--genre-index")
    parser.add_argument("--reference", type=Path, default=DEFAULT_REFERENCE, help="movie_reference.tsv cho title")
    parser.add_argument("--target-prefix", default="", choices=["", "dev_p4_"])
    parser.add_argument("--snapshot-version", help="mặc định giờ UTC tới mili giây")
    parser.add_argument("--timeline-mode", default=TIMELINE_MODE)
    parser.add_argument("--io-mode", default="fixture", choices=["fixture", "distributed"],
                        help="fixture đọc/ghi qua REST (writer dùng chung); distributed cần SPARK_ES_PACKAGE")
    parser.add_argument("--history-only", action="store_true", help="chỉ upsert history, không build current")
    parser.add_argument("--dry-run", action="store_true", help="tính + READY check, không ghi ES")
    args = parser.parse_args(argv)

    source: dict[str, Any] = {}
    if args.source_report:
        source = json.loads(args.source_report.read_text(encoding="utf-8"))
        if source.get("status") != "snapshot_pass":
            parser.error(f"{args.source_report} không ở trạng thái snapshot_pass")
    complete_through = args.source_complete_through or source.get("source_complete_through")
    complete_basis = args.complete_basis or source.get("complete_basis")
    if not complete_through or not complete_basis:
        parser.error("cần --source-report hoặc cả --source-complete-through và --complete-basis")
    indices = {i["family"]: i["index"] for i in source.get("indices", [])}

    from modules.elasticsearch.common.config.es_client import ESClient
    from modules.spark_sql.common.runtime.spark_session import create_spark_sql_session

    version = args.snapshot_version or version_tag()
    client = ESClient(owner="p4")  # nạp .env trước khi tạo SparkSession (es.nodes, tài khoản ES)
    spark = create_spark_sql_session(app_name=f"p4-growth-{version.lower()}")
    try:
        run_pipeline(
            spark=spark, client=client,
            movie_index=args.movie_index or indices.get("movie_realtime_stats", SOURCE_VIEWS["rt_movie"][0]),
            genre_index=args.genre_index or indices.get("genre_realtime", SOURCE_VIEWS["rt_genre"][0]),
            reference=args.reference, complete_through=complete_through, complete_basis=complete_basis,
            version=version, target_prefix=args.target_prefix, timeline_mode=args.timeline_mode,
            io_mode=args.io_mode, history_only=args.history_only, dry_run=args.dry_run,
            source_snapshot=source.get("snapshot_id"))
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
