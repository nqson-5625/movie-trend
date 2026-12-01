"""Lane movielens_realtime (P4.4-P4.6): SQL phải tái tạo đúng fixture, READY check chặn snapshot lỗi, query 7/8 đúng.

Fixture contracts/phase2/movielens_realtime/fixtures do build_fixtures.py tính độc lập bằng Python; SQL khớp từng dòng
fixture nghĩa là khớp contract mục 5, 6, 6.2. Query 8 dùng thêm phía Batch contracts/phase2/movie_batch/fixtures/query8
(P2, T = 2018-09-20T11:00:00Z). Kỳ vọng của query 7/8 tính lại bằng Python thuần ngay trong test.
Chạy offline, không cần Elasticsearch:
    .venv/bin/python -m pytest modules/spark_sql/tests/lanes/test_movielens_realtime_sql.py -q
"""
from __future__ import annotations

import json
from collections import defaultdict
from contextlib import contextmanager
from datetime import timedelta
from pathlib import Path

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import functions as F  # noqa: E402

from modules.elasticsearch.lanes.movielens_realtime.load_fixtures import build_records  # noqa: E402
from modules.spark_sql.common.readers.es_reader import rows_to_dataframe  # noqa: E402
from modules.spark_sql.common.runtime.spark_session import create_spark_sql_session  # noqa: E402
from modules.spark_sql.common.writers.analytics_writer import (  # noqa: E402
    ANALYTICS_KEY_COLUMNS,
    prepare_analytics_records,
    validate_analytics_dataframe,
)
from modules.spark_sql.lanes.movielens_realtime.job import (  # noqa: E402
    BUSINESS_FIELDS,
    WINDOW_SECONDS,
    build_current,
    build_ready_report,
    build_history,
    check_current,
    check_sources,
    collect_utc,
    current_errors,
    fmt_utc,
    history_at_windows,
    load_reference_rows,
    parse_utc,
    ready_marker,
    register_reference,
    selected_windows,
    with_common_columns,
    write_json,
)
from modules.spark_sql.lanes.movielens_realtime.queries import (  # noqa: E402
    q07_top_growth,
    q08_batch_vs_realtime,
    register_history,
)

ROOT = Path(__file__).resolve().parents[4]
FIXTURES = ROOT / "contracts/phase2/movielens_realtime/fixtures"
Q8_FIXTURES = ROOT / "contracts/phase2/movie_batch/fixtures/query8"
REFERENCE_SAMPLE = ROOT / "contracts/samples/movie-reference.sample.tsv"
SCHEMA_VERSION = "phase2-3.0"


def read_jsonl(path: Path) -> list[dict]:
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line]


def fixture(name: str) -> list[dict]:
    return read_jsonl(FIXTURES / f"{name}.jsonl")


MANIFEST = json.loads((FIXTURES / "snapshots.json").read_text(encoding="utf-8"))
SNAPSHOTS = MANIFEST["snapshots"]
GENERATION = MANIFEST["history_generation"]


def canonical(rows: list[dict]) -> list[str]:
    return sorted(json.dumps(r, sort_keys=True) for r in rows)


def without_id(records: list[dict]) -> list[dict]:
    return [{k: v for k, v in r.items() if k != "_id"} for r in records]


@pytest.fixture(scope="module")
def spark():
    session = create_spark_sql_session(app_name="test-p4-movielens-realtime")
    register_sources(session, fixture("movie_realtime_stats"), fixture("genre_realtime"))
    register_reference(session, REFERENCE_SAMPLE)
    yield session
    session.stop()


def register_sources(spark, movies: list[dict], genres: list[dict]) -> None:
    rows_to_dataframe(spark, "rt_movie", movies).createOrReplaceTempView("rt_movie")
    rows_to_dataframe(spark, "rt_genre", genres).createOrReplaceTempView("rt_genre")


@contextmanager
def sources(spark, movies: list[dict], genres: list[dict] | None = None):
    """Tạm thay view rt_movie/rt_genre cho một test, trả lại fixture gốc sau đó."""
    register_sources(spark, movies, genres if genres is not None else fixture("genre_realtime"))
    try:
        yield
    finally:
        register_sources(spark, fixture("movie_realtime_stats"), fixture("genre_realtime"))


@pytest.fixture(scope="module")
def history(spark):
    boundary = max(s["source_complete_through"] for s in SNAPSHOTS)
    df = build_history(spark).filter(F.col("window_end") <= F.to_timestamp(F.lit(boundary)))
    return with_common_columns(df, SCHEMA_VERSION, GENERATION["analytics_run_id"], GENERATION["published_at"]).cache()


def current_df(spark, history, snap: dict):
    run_id = read_jsonl(FIXTURES / snap["fixture_file"])[0]["analytics_run_id"]
    df = build_current(spark, history, snap["source_complete_through"], snap["snapshot_version"])
    return with_common_columns(df, SCHEMA_VERSION, run_id, snap["published_at"])


# ---------------- source + reference ----------------

def test_fixture_sources_pass_source_checks(spark):
    summary = check_sources(spark)
    events = sum(r["interaction_count"] for r in fixture("movie_realtime_stats") if r["window_size"] == "10m")
    assert summary["rt_movie"]["10m"]["interaction_count"] == summary["rt_movie"]["1h"]["interaction_count"] == events
    assert summary["rt_genre"]["10m"]["interaction_count"] == summary["rt_genre"]["1h"]["interaction_count"]


def _shift(row: dict, **changes) -> dict:
    return {**row, **changes}


BROKEN_SOURCES = {
    "misaligned_start": lambda rows: [_shift(rows[0], window_start="2018-09-20T09:11:00Z",
                                             window_end="2018-09-20T09:21:00Z")] + rows[1:],
    "wrong_duration": lambda rows: [_shift(rows[0], window_end="2018-09-20T10:10:00Z")] + rows[1:],
    "unknown_size": lambda rows: [_shift(rows[0], window_size="5m")] + rows[1:],
    "duplicate_grain": lambda rows: rows + rows[:1],
    "missing_window_in_one_size": lambda rows: [r for r in rows if r is not next(
        x for x in rows if x["window_size"] == "1h")],
    "count_mismatch": lambda rows: [_shift(rows[0], rating_count=rows[0]["rating_count"] + 1)] + rows[1:],
    "avg_not_sum_over_count": lambda rows: [_shift(rows[0], avg_rating=rows[0]["avg_rating"] + 0.5)] + rows[1:],
}


@pytest.mark.parametrize("case", sorted(BROKEN_SOURCES))
def test_source_checks_reject_broken_source(spark, case):
    with sources(spark, BROKEN_SOURCES[case](fixture("movie_realtime_stats"))):
        with pytest.raises(ValueError):
            check_sources(spark)


def test_reference_rejects_duplicate_movie_id(tmp_path):
    lines = REFERENCE_SAMPLE.read_text(encoding="utf-8").splitlines()
    bad = tmp_path / "ref.tsv"
    bad.write_text("\n".join(lines + lines[1:2]) + "\n", encoding="utf-8")
    with pytest.raises(ValueError, match="lặp lại"):
        load_reference_rows(bad)


# ---------------- history ----------------

def test_history_sql_reproduces_fixture_rows_exactly(history):
    validate_analytics_dataframe(history, "analytics_growth")
    records = prepare_analytics_records(history, ANALYTICS_KEY_COLUMNS["analytics_growth"], "analytics_growth")
    assert canonical(without_id(records)) == canonical(fixture("analytics_growth"))


def test_history_ids_match_fixture_loader(history):
    """_id Spark tạo phải trùng _id loader fixture tạo, để hai đường ghi không sinh hai bản."""
    spark_ids = {r["_id"] for r in prepare_analytics_records(history, ANALYTICS_KEY_COLUMNS["analytics_growth"])}
    assert spark_ids == {r["_id"] for r in build_records("analytics_growth", fixture("analytics_growth"))}


def test_history_never_mixes_window_sizes(history):
    """previous luôn cùng size: 1h không bao giờ lấy previous từ cửa sổ 10m và ngược lại."""
    rows = collect_utc(history)
    by_key = {(r["window_size"], r["window_start"], r["entity_type"], r["entity_key"]): r for r in rows}
    for r in rows:
        if r["previous_window_present"]:
            prev_start = fmt_utc(parse_utc(r["window_start"]) - timedelta(seconds=WINDOW_SECONDS[r["window_size"]]))
            prev = by_key[(r["window_size"], prev_start, r["entity_type"], r["entity_key"])]
            assert prev["current_window_count"] == r["previous_window_count"]


# ---------------- current snapshot ----------------

@pytest.mark.parametrize("snap", SNAPSHOTS, ids=lambda s: s["snapshot_version"])
def test_current_sql_reproduces_each_published_snapshot(spark, history, snap):
    df = current_df(spark, history, snap)
    validate_analytics_dataframe(df, "analytics_growth_current")
    rows, selected, run_id = check_current(df, history, snap["source_complete_through"], snap["snapshot_version"])
    assert run_id == snap["history_analytics_run_id"]
    records = prepare_analytics_records(df, ANALYTICS_KEY_COLUMNS["analytics_growth_current"],
                                        "analytics_growth_current")
    expected = read_jsonl(FIXTURES / snap["fixture_file"])
    assert canonical(without_id(records)) == canonical(expected)
    assert {r["_id"] for r in records} == {r["_id"] for r in build_records("analytics_growth_current", expected)}
    assert selected == {s: next(r["selected_window_start"] for r in expected if r["window_size"] == s)
                        for s in ("10m", "1h")}


def test_newer_incomplete_window_is_never_selected(spark, history):
    """Source có cửa sổ 12:00 chưa complete; history materialized không chứa chúng."""
    boundary = SNAPSHOTS[-1]["source_complete_through"]
    source_history = build_history(spark)
    newest = {r["window_size"]: r["w"] for r in collect_utc(
        source_history.groupBy("window_size").agg(F.max("window_start").alias("w")))}
    selected = selected_windows(history, boundary)
    for size in ("10m", "1h"):
        assert newest[size] > selected[size], "fixture phải có cửa sổ mới hơn W nhưng chưa complete"
        assert not history.filter(F.col("window_end") > F.to_timestamp(F.lit(boundary))).count()
        rows = collect_utc(build_current(spark, history, boundary, "t").filter(F.col("window_size") == size))
        assert {r["window_start"] for r in rows} == {selected[size]}
        assert all(r["window_end"] <= boundary for r in rows)


def test_boundary_inside_a_window_picks_last_finished_window(history):
    """Mốc 11:55: cửa sổ 10m 11:50 chưa kết thúc nên W = 11:40; 1h 11:00 chưa kết thúc nên W = 10:00."""
    assert selected_windows(history, "2018-09-20T11:55:00Z") == {"10m": "2018-09-20T11:40:00Z",
                                                                 "1h": "2018-09-20T10:00:00Z"}


def test_size_without_complete_window_fails_the_whole_snapshot(history):
    """Mốc 09:30: 10m đã có cửa sổ complete nhưng 1h chưa có -> không build nửa bộ (contract 6.2 bước 4)."""
    with pytest.raises(ValueError, match="1h"):
        selected_windows(history, "2018-09-20T09:30:00Z")


def test_current_requires_one_pinned_history_generation(spark, history):
    mixed = history.limit(1).withColumn("analytics_run_id", F.lit("other-generation")).unionByName(history)
    with pytest.raises(ValueError, match="generation"):
        build_current(spark, mixed, SNAPSHOTS[-1]["source_complete_through"], "t")


@pytest.fixture(scope="module")
def valid_snapshot(spark, history):
    snap = SNAPSHOTS[-1]
    rows, selected, run_id = check_current(current_df(spark, history, snap), history,
                                           snap["source_complete_through"], snap["snapshot_version"])
    return snap, rows, selected, run_id, history_at_windows(history, selected)


def _incomplete(rows: list[dict], at_w: dict, history_rows: list[dict]) -> list[dict]:
    """Thay một cửa sổ 10m bằng cửa sổ nguồn chưa complete."""
    boundary = rows[0]["source_complete_through"]
    newer = next(h for h in fixture("movie_realtime_stats")
                 if h["window_size"] == "10m" and h["window_end"] > boundary)
    return [{**r, "window_start": newer["window_start"], "window_end": newer["window_end"],
             "selected_window_start": newer["window_start"]} if r["window_size"] == "10m" else r
            for r in rows]


BROKEN_CURRENT = {
    "missing_size_1h": lambda rows, *_: [r for r in rows if r["window_size"] != "1h"],
    "missing_entity_genre": lambda rows, *_: [r for r in rows if r["entity_type"] != "genre"],
    "missing_one_entity": lambda rows, *_: rows[1:],
    "duplicate_key": lambda rows, *_: rows + rows[:1],
    "incomplete_window_selected": _incomplete,
    "business_field_drift": lambda rows, *_: [{**rows[0], "current_window_count": rows[0]["current_window_count"] + 1}]
    + rows[1:],
    "score_coerced_to_zero": lambda rows, *_: [
        {**r, "previous_window_count": 0, "trending_score": float(r["current_window_count"])}
        if not r["previous_window_present"] else r for r in rows],
    # 09:00 không phải W của size nào ở snapshot mới nhất
    "wrong_selected_window_start": lambda rows, *_: [{**rows[0], "selected_window_start": "2018-09-20T09:00:00Z"}]
    + rows[1:],
    "mixed_snapshot_version": lambda rows, *_: [{**rows[0], "snapshot_version": "other"}] + rows[1:],
    "unknown_size": lambda rows, *_: rows + [{**rows[0], "window_size": "5m"}],
}


@pytest.mark.parametrize("case", sorted(BROKEN_CURRENT))
def test_ready_check_rejects_broken_candidate(valid_snapshot, history, case):
    """Ca lỗi contract 6.2 bước 3-4 / mục 12 dựng từ snapshot hợp lệ mới nhất: READY check phải từ chối."""
    snap, rows, selected, run_id, at_w = valid_snapshot
    assert current_errors(rows, at_w, selected, snap["source_complete_through"], snap["snapshot_version"],
                          run_id) == []
    candidate = BROKEN_CURRENT[case]([dict(r) for r in rows], at_w, collect_utc(history))
    assert current_errors(candidate, at_w, selected, snap["source_complete_through"], snap["snapshot_version"],
                          run_id), case


def test_ready_marker_counts_each_size_and_entity(valid_snapshot):
    _snap, rows, selected, _run, _ = valid_snapshot
    marker = ready_marker(rows, selected)
    for size in ("10m", "1h"):
        assert marker[size]["selected_window_start"] == selected[size]
        for entity in ("movie", "genre"):
            part = [r for r in rows if r["window_size"] == size and r["entity_type"] == entity]
            info = marker[size]["entities"][entity]
            assert info["row_count"] == len(part) > 0
            assert info["previous_present"] + info["previous_missing"] == len(part)
            assert len(info["sha256"]) == 64


def _report(valid_snapshot, alias: str) -> dict:
    snap, rows, selected, _run, _ = valid_snapshot
    return build_ready_report(
        alias_name=alias, physical_index=f"{alias}-v{snap['snapshot_version']}", version=snap["snapshot_version"],
        analytics_run_id="growth-current-x", schema_version=SCHEMA_VERSION, rows=rows, selected=selected,
        complete_through=snap["source_complete_through"], complete_basis="fixture_declared_watermark",
        published_at=snap["published_at"], history={}, sources={}, reference=str(REFERENCE_SAMPLE))


def test_ready_report_is_accepted_by_shared_versioned_publisher(valid_snapshot, tmp_path):
    """Publisher của P5 đọc report này, kiểm allowlist/tên physical/row_count/mapping fields của growth-current."""
    from modules.elasticsearch.common.publication.versioned_publisher import (
        load_versioned_ready_report, validate_versioned_ready_report)
    path = tmp_path / "ready.json"
    write_json(path, _report(valid_snapshot, "analytics_growth_current"))
    report = load_versioned_ready_report(path)
    validate_versioned_ready_report(report)
    assert report.row_count == len(valid_snapshot[1])
    assert {"snapshot_version", "source_complete_through", "history_analytics_run_id"} <= set(
        report.required_mapping_fields)


def test_dev_ready_report_cannot_be_published_to_canonical_alias(valid_snapshot, tmp_path):
    from modules.elasticsearch.common.publication.versioned_publisher import (
        load_versioned_ready_report, validate_versioned_ready_report)
    path = tmp_path / "ready.json"
    write_json(path, _report(valid_snapshot, "dev_p4_analytics_growth_current"))
    with pytest.raises(ValueError, match="allowlist"):
        validate_versioned_ready_report(load_versioned_ready_report(path))


# ---------------- query 7 ----------------

def expected_top(size: str, start: str, entity_type: str) -> list[str]:
    rows = [r for r in fixture("analytics_growth") if (r["window_size"], r["window_start"], r["entity_type"]) == (
        size, start, entity_type) and r["previous_window_present"]]
    rows.sort(key=lambda r: (-r["trending_score"], -r["current_window_count"], r["movieId"] or 0, r["entity_key"]))
    return [r["entity_key"] for r in rows]


@pytest.mark.parametrize("size", ["10m", "1h"])
@pytest.mark.parametrize("entity_type", ["movie", "genre"])
def test_q07_ranks_exact_adjacent_growth_of_one_window(spark, history, size, entity_type):
    register_history(spark)
    start = selected_windows(history, SNAPSHOTS[-1]["source_complete_through"])[size]
    got = collect_utc(q07_top_growth(spark, size, start, entity_type, top_n=100))
    assert [r["entity_key"] for r in got] == expected_top(size, start, entity_type)
    assert [r["rank_in_window"] for r in got] == list(range(1, len(got) + 1))
    assert {(r["window_size"], r["window_start"]) for r in got} <= {(size, start)}, "đúng một size, một cửa sổ"
    assert all(r["previous_window_present"] and r["trending_score"] is not None for r in got)


def test_q07_missing_previous_stays_null_and_unranked(spark):
    """Phim 999001 10m 11:50 có cửa sổ 11:30 nhưng thiếu 11:40: không có hạng, score NULL, không coi là tăng từ 0."""
    register_history(spark)
    default = collect_utc(q07_top_growth(spark, "10m", "2018-09-20T11:50:00Z", "movie", top_n=100))
    assert "999001" not in {r["entity_key"] for r in default}
    full = collect_utc(q07_top_growth(spark, "10m", "2018-09-20T11:50:00Z", "movie", top_n=100,
                                      include_missing_previous=True))
    tail = [r for r in full if r["entity_key"] == "999001"]
    assert len(tail) == 1 and tail[0]["rank_in_window"] is None and tail[0]["trending_score"] is None
    assert tail[0]["previous_window_count"] is None and tail[0]["title"] is None
    assert tail[0]["entity_name"] == "MovieLens 999001", "thiếu title vẫn có name cho dashboard"
    assert full[-1]["entity_key"] == "999001", "dòng không có hạng đứng sau mọi dòng có hạng"


def test_q07_top_n_and_tie_break(spark):
    register_history(spark)
    got = collect_utc(q07_top_growth(spark, "10m", "2018-09-20T11:50:00Z", "movie", top_n=1))
    assert [r["entity_key"] for r in got] == expected_top("10m", "2018-09-20T11:50:00Z", "movie")[:1]


@pytest.mark.parametrize("kwargs", [{"window_size": "5m", "window_start": "2018-09-20T11:50:00Z"},
                                    {"window_size": "1h", "window_start": "2018-09-20T11:50:00Z"},
                                    {"window_size": "10m", "window_start": "2018-09-20T11:50:00Z",
                                     "entity_type": "all"}])
def test_q07_rejects_mixed_or_invalid_window(spark, kwargs):
    with pytest.raises(ValueError):
        q07_top_growth(spark, **kwargs)


# ---------------- query 8 ----------------

Q8_T = json.loads((Q8_FIXTURES / "manifest.json").read_text(encoding="utf-8"))["batch_cutoff_time"]
COMPLETE_THROUGH = max(s["source_complete_through"] for s in SNAPSHOTS if s["status"] == "READY")


@contextmanager
def batch_views(spark, daily: list[dict], movies: list[dict]):
    rows_to_dataframe(spark, "batch_movie_daily", daily).createOrReplaceTempView("batch_movie_daily")
    rows_to_dataframe(spark, "batch_movie", movies).createOrReplaceTempView("batch_movie")
    yield


def q8_batch() -> tuple[list[dict], list[dict]]:
    return read_jsonl(Q8_FIXTURES / "movie_daily_stats.jsonl"), read_jsonl(Q8_FIXTURES / "movie_batch_stats.jsonl")


def window_sums(windows: list[dict]) -> dict[int, tuple[int, float]]:
    acc = defaultdict(lambda: [0, 0.0])
    for w in windows:
        acc[w["movieId"]][0] += w["interaction_count"]
        acc[w["movieId"]][1] += w["rating_sum"]
    return {m: (c, s) for m, (c, s) in acc.items()}


@pytest.mark.parametrize("size", ["10m", "1h"])
@pytest.mark.parametrize("level", ["complete", "all"])
def test_q08_batch_plus_realtime_after_t_counts_every_rating_once(spark, size, level):
    """Batch (< T) + RT (>= T, một size) = mọi cửa sổ của size đó tới mốc; không đếm trùng phần trước T."""
    bound = COMPLETE_THROUGH if level == "complete" else None
    windows = [w for w in fixture("movie_realtime_stats") if w["window_size"] == size]
    upto = [w for w in windows if bound is None or w["window_end"] <= bound]
    daily, movies = q8_batch()
    with batch_views(spark, daily, movies):
        got = {r["movieId"]: r for r in collect_utc(q08_batch_vs_realtime(spark, size, bound))}
    batch = {r["movieId"]: (r["interaction_count"], r["rating_sum"]) for r in daily}
    rt = window_sums([w for w in upto if w["window_start"] >= Q8_T])
    combined = window_sums(upto)
    assert set(got) == set(batch) | set(rt) == set(combined)
    for movie, r in got.items():
        assert (r["batch_interaction_count"], r["rt_interaction_count"]) == (batch.get(movie, (0, 0))[0],
                                                                            rt.get(movie, (0, 0))[0])
        assert r["combined_interaction_count"] == combined[movie][0]
        assert r["combined_rating_sum"] == pytest.approx(combined[movie][1])
        assert r["combined_avg_rating"] == pytest.approx(combined[movie][1] / combined[movie][0])
        assert (r["in_batch"], r["in_realtime"]) == (movie in batch, movie in rt)
        assert (r["window_size"], r["batch_cutoff_time"], r["rt_complete_through"]) == (size, Q8_T, bound)
    naive = sum(c for c, _ in batch.values()) + sum(w["interaction_count"] for w in upto)
    assert naive - sum(r["combined_interaction_count"] for r in got.values()) == sum(c for c, _ in batch.values()), \
        "cộng thẳng Batch + mọi cửa sổ (không lọc T) đếm trùng đúng phía Batch"


def test_q08_covers_batch_only_and_realtime_only_movies(spark):
    daily, movies = q8_batch()
    with batch_views(spark, daily, movies):
        got = {r["movieId"]: r for r in collect_utc(q08_batch_vs_realtime(spark, "10m", COMPLETE_THROUGH))}
    batch_only = [m for m, r in got.items() if r["in_batch"] and not r["in_realtime"]]
    rt_only = [m for m, r in got.items() if r["in_realtime"] and not r["in_batch"]]
    assert batch_only == [590] and got[590]["rt_interaction_count"] == 0
    assert rt_only == [999001] and got[999001]["batch_interaction_count"] == 0 and got[999001]["title"] is None
    assert got[999001]["entity_name"] == "MovieLens 999001"
    assert got[218]["title"] == got[218]["entity_name"] == "Boys on the Side (1995)"
    assert all(r["movieId"] is not None and r["entity_name"] for r in got.values()), "mọi dòng có cả ID và name"


def test_q08_complete_level_drops_incomplete_windows(spark):
    daily, movies = q8_batch()
    with batch_views(spark, daily, movies):
        complete = sum(r["rt_interaction_count"] for r in collect_utc(
            q08_batch_vs_realtime(spark, "10m", COMPLETE_THROUGH)))
        everything = sum(r["rt_interaction_count"] for r in collect_utc(q08_batch_vs_realtime(spark, "10m")))
    incomplete = sum(w["interaction_count"] for w in fixture("movie_realtime_stats")
                     if w["window_size"] == "10m" and w["window_end"] > COMPLETE_THROUGH)
    assert everything - complete == incomplete > 0


def test_q08_with_real_cutoff_has_empty_realtime_side(spark):
    """T thật = 2018-10-01: replay MovieLens hiện có đều trước T nên phía Realtime rỗng (contract mục 8.1)."""
    real_t = MANIFEST["batch_cutoff_time"]
    daily, movies = q8_batch()
    with batch_views(spark, [{**r, "batch_cutoff_time": real_t} for r in daily],
                     [{**r, "batch_cutoff_time": real_t} for r in movies]):
        got = collect_utc(q08_batch_vs_realtime(spark, "1h"))
    assert got and all(r["rt_interaction_count"] == 0 and not r["in_realtime"] for r in got)


@pytest.mark.parametrize("size, off", [("10m", "2018-09-20T11:35:00Z"), ("1h", "2018-09-20T11:05:00Z")])
def test_q08_rejects_cutoff_cutting_a_window(spark, size, off):
    """T rơi giữa một cửa sổ có dữ liệu (10m 11:30-11:40, 1h 11:00-12:00) thì không tách sạch được hai nguồn."""
    daily, movies = q8_batch()
    with batch_views(spark, [{**r, "batch_cutoff_time": off} for r in daily],
                     [{**r, "batch_cutoff_time": off} for r in movies]):
        with pytest.raises(ValueError, match="cắt ngang"):
            q08_batch_vs_realtime(spark, size)


def test_q08_rejects_mixed_batch_runs(spark):
    daily, movies = q8_batch()
    mixed = daily[:1] + [{**r, "batch_cutoff_time": "2018-10-01T00:00:00Z"} for r in daily[1:]]
    with batch_views(spark, mixed, movies):
        with pytest.raises(ValueError, match="một Batch run"):
            q08_batch_vs_realtime(spark, "1h")


def test_q08_rejects_same_cutoff_from_different_batch_runs(spark):
    daily, movies = q8_batch()
    with batch_views(spark, daily + [{**daily[0], "batch_run_id": "other-run"}], movies):
        with pytest.raises(ValueError, match="một Batch run"):
            q08_batch_vs_realtime(spark, "1h")


def test_q08_rejects_batch_views_from_different_runs(spark):
    daily, movies = q8_batch()
    with batch_views(spark, daily, [{**r, "batch_run_id": "other-run"} for r in movies]):
        with pytest.raises(ValueError, match="khác batch_run_id"):
            q08_batch_vs_realtime(spark, "1h")
