"""run_pipeline của lane movielens_realtime (P4.4/P4.6) với một Elasticsearch giả trong bộ nhớ.

Phủ các ca contract mục 9 (P4), 11.1 và 12 cần chứng minh bằng test, không chỉ chạy tay:
  - Bulk lỗi một phần ở current -> không có READY report, version bị đánh REJECTED và publisher từ chối;
  - Bulk lỗi ở history -> không tạo physical current;
  - chạy lại (replay cùng source) -> history không nhân đôi, không giảm count; version cũ giữ nguyên (bất biến);
  - dùng lại snapshot_version -> từ chối trước khi ghi; thiếu template / source lỗi / dry-run -> không ghi gì.
FakeES áp mapping dynamic=strict lấy từ chính index template của các lane, nên field thừa cũng làm Bulk lỗi như ES thật.
    .venv/bin/python -m pytest modules/spark_sql/tests/lanes/test_movielens_realtime_job.py -q
"""
from __future__ import annotations

import fnmatch
import json
from collections import defaultdict
from pathlib import Path

import pytest

pytest.importorskip("pyspark")

from modules.elasticsearch.common.config.es_client import (  # noqa: E402
    BulkItemError,
    BulkOperationError,
    BulkResult,
)
from modules.elasticsearch.common.publication.versioned_publisher import (  # noqa: E402
    load_versioned_ready_report,
    validate_versioned_ready_report,
)
from modules.elasticsearch.lanes.movielens_realtime.load_fixtures import build_records  # noqa: E402
from modules.spark_sql.common.runtime.spark_session import create_spark_sql_session  # noqa: E402
from modules.spark_sql.lanes.movielens_realtime.job import run_pipeline  # noqa: E402

ROOT = Path(__file__).resolve().parents[4]
FIXTURES = ROOT / "contracts/phase2/movielens_realtime/fixtures"
LANES = ROOT / "modules/elasticsearch/lanes"
COMPONENTS = ROOT / "modules/elasticsearch/common/templates/components"
REFERENCE_SAMPLE = ROOT / "contracts/samples/movie-reference.sample.tsv"
MOVIE_SRC, GENRE_SRC = "movie_realtime_stats", "genre_realtime"
BOUNDARY = json.loads((FIXTURES / "snapshots.json").read_text(encoding="utf-8"))["snapshots"][-1][
    "source_complete_through"]


def read_jsonl(name: str) -> list[dict]:
    return [json.loads(line) for line in (FIXTURES / name).read_text(encoding="utf-8").splitlines() if line]


def _template_properties() -> list[tuple[int, list[str], set[str]]]:
    out = []
    for path in LANES.glob("*/templates/*.json"):
        tpl = json.loads(path.read_text(encoding="utf-8"))
        props = {}
        for comp in tpl["composed_of"]:
            c = json.loads((COMPONENTS / f"{comp.removeprefix('movie_trend_')}.json").read_text(encoding="utf-8"))
            props.update(c["template"].get("mappings", {}).get("properties", {}))
        props.update(tpl["template"]["mappings"]["properties"])
        out.append((tpl["priority"], tpl["index_patterns"], set(props)))
    return out


TEMPLATES = _template_properties()


class _Resp:
    def __init__(self, payload: dict):
        self._payload = payload

    def json(self) -> dict:
        return self._payload


class FakeES:
    """Đủ API ESClient mà job dùng: tạo/đếm/refresh index, Bulk có lỗi từng item, PIT, search term + aggs."""

    owner = "p4"

    def __init__(self, *, templates: bool = True):
        self.indices: dict[str, dict[str, dict]] = {}
        self.fail_next: dict[str, int] = {}  # index -> số item đầu tiên sẽ lỗi ở lần Bulk kế tiếp
        self.templates = templates
        self.bulk_calls: list[str] = []

    def mapping(self, index: str) -> set[str] | None:
        if not self.templates:
            return None
        hits = [(p, props) for p, patterns, props in TEMPLATES if any(fnmatch.fnmatchcase(index, x) for x in patterns)]
        return max(hits, key=lambda h: h[0])[1] if hits else None

    def _request(self, method: str, path: str, **_kw) -> _Resp:
        assert (method, path.rsplit("/", 1)[0]) == ("POST", "/_index_template/_simulate_index")
        props = self.mapping(path.rsplit("/", 1)[1])
        if props is None:
            return _Resp({"template": {"mappings": {}}})
        return _Resp({"template": {"mappings": {"dynamic": "strict", "properties": {p: {} for p in props}}}})

    def index_exists(self, name: str) -> bool:
        return name in self.indices

    def create_index(self, name: str, body=None, *, require_absent: bool = True) -> dict:
        if require_absent and name in self.indices:
            raise ValueError(f"Physical index đã tồn tại và không được tái sử dụng: {name}")
        self.indices.setdefault(name, {})
        return {"acknowledged": True}

    def delete_index(self, name: str, ignore_missing: bool = True) -> None:
        self.indices.pop(name, None)

    def refresh(self, name: str) -> dict:
        return {}

    def count(self, name: str) -> int:
        return len(self.indices.get(name, {}))

    def bulk_upsert(self, index_name, records, id_field="_id", batch_size=1000, refresh=False, raise_on_error=True):
        self.bulk_calls.append(index_name)
        allowed = self.mapping(index_name) or set()
        docs = self.indices.setdefault(index_name, {})
        failing, errors = self.fail_next.pop(index_name, 0), []
        records = list(records)
        for i, rec in enumerate(records):
            doc = {k: v for k, v in rec.items() if k != id_field}
            if i < failing or set(doc) - allowed:
                errors.append(BulkItemError(index_name, rec[id_field], 400, "mapper_parsing_exception", "injected"))
                continue
            docs[rec[id_field]] = doc
        result = BulkResult(index_name, len(records), len(records) - len(errors), len(errors), errors)
        if errors and raise_on_error:
            raise BulkOperationError(result)
        return result

    def search_all_pit(self, index, page_size=5000, keep_alive="2m", query=None, include_id=True):
        assert query is None
        return [dict(d) for d in self.indices[index].values()]

    def search(self, index: str, body: dict) -> dict:
        docs = list(self.indices[index].values())
        if "query" in body:
            ((field, value),) = body["query"]["term"].items()
            docs = [d for d in docs if d.get(field) == value]
        return {"hits": {"total": {"value": len(docs)}}, "aggregations": self._aggs(docs, body.get("aggs", {}))}

    def _aggs(self, docs: list[dict], aggs: dict) -> dict:
        out = {}
        for name, agg in aggs.items():
            if "sum" in agg:
                out[name] = {"value": float(sum(d.get(agg["sum"]["field"]) or 0 for d in docs))}
            else:
                groups = defaultdict(list)
                for d in docs:
                    groups[d[agg["terms"]["field"]]].append(d)
                out[name] = {"buckets": [{"key": k, "key_as_string": k, "doc_count": len(v),
                                          **self._aggs(v, agg.get("aggs", {}))} for k, v in sorted(groups.items())]}
        return out

    def run_ids(self, index: str) -> set[str]:
        return {d["analytics_run_id"] for d in self.indices[index].values()}


def seeded(**kwargs) -> FakeES:
    es = FakeES(**kwargs)
    for family, index in (("movie_realtime_stats", MOVIE_SRC), ("genre_realtime", GENRE_SRC)):
        es.indices[index] = {r["_id"]: {k: v for k, v in r.items() if k != "_id"}
                             for r in build_records(family, read_jsonl(f"{family}.jsonl"))}
    return es


@pytest.fixture(scope="module")
def spark():
    session = create_spark_sql_session(app_name="test-p4-growth-pipeline")
    yield session
    session.stop()


def run(spark, es: FakeES, tmp_path: Path, version: str, **kwargs) -> dict:
    return run_pipeline(spark=spark, client=es, movie_index=MOVIE_SRC, genre_index=GENRE_SRC,
                        reference=REFERENCE_SAMPLE, complete_through=kwargs.pop("complete_through", BOUNDARY),
                        complete_basis="fixture_declared_watermark", version=version, report_dir=tmp_path, **kwargs)


def test_full_run_writes_history_current_and_publishable_ready_report(spark, tmp_path):
    es = seeded()
    summary = run(spark, es, tmp_path, "t1")
    assert summary["status"] == "READY" and summary["current_rows"] == 22
    expected_history = [r for r in read_jsonl("analytics_growth.jsonl") if r["window_end"] <= BOUNDARY]
    assert es.count("analytics_growth") == len(expected_history)
    assert all(d["window_end"] <= BOUNDARY for d in es.indices["analytics_growth"].values())
    assert es.count("analytics_growth_current-vt1") == 22
    report = load_versioned_ready_report(tmp_path / "p4_growth_current_ready_t1.json")
    validate_versioned_ready_report(report)
    assert (report.physical_index, report.row_count) == ("analytics_growth_current-vt1", 22)


def test_rerun_on_same_source_neither_duplicates_nor_loses_history(spark, tmp_path):
    """Replay/restart chạy lại job: history upsert theo full key nên số dòng và tổng giữ nguyên; version cũ bất biến."""
    es = seeded()
    run(spark, es, tmp_path, "t1")
    first = {k: dict(v) for k, v in es.indices["analytics_growth"].items()}
    old_current = {k: dict(v) for k, v in es.indices["analytics_growth_current-vt1"].items()}
    run(spark, es, tmp_path, "t2")
    history = es.indices["analytics_growth"]
    assert set(history) == set(first), "cùng _id, không nhân đôi, không mất dòng"
    strip = ("analytics_run_id", "published_at")
    assert all({k: v for k, v in history[i].items() if k not in strip} ==
               {k: v for k, v in first[i].items() if k not in strip} for i in history), "business field không đổi"
    assert es.run_ids("analytics_growth") == {"growth-history-t2"}, "history là đúng một generation sau khi chạy lại"
    assert es.indices["analytics_growth_current-vt1"] == old_current, "physical version cũ không bị ghi lại"
    assert es.count("analytics_growth_current-vt2") == 22


def test_reused_snapshot_version_is_refused_before_any_write(spark, tmp_path):
    es = seeded()
    run(spark, es, tmp_path, "t1")
    calls = len(es.bulk_calls)
    with pytest.raises(ValueError, match="không được tái sử dụng"):
        run(spark, es, tmp_path, "t1")
    assert len(es.bulk_calls) == calls


def test_partial_bulk_failure_on_current_rejects_version_without_ready(spark, tmp_path):
    """Contract 12: Bulk HTTP 200 nhưng có item lỗi -> không READY, physical đánh REJECTED, publisher không nhận."""
    es = seeded()
    es.fail_next["analytics_growth_current-vt1"] = 1
    with pytest.raises(BulkOperationError):
        run(spark, es, tmp_path, "t1")
    assert not (tmp_path / "p4_growth_current_ready_t1.json").exists()
    rejected = tmp_path / "p4_growth_current_rejected_t1.json"
    assert json.loads(rejected.read_text(encoding="utf-8"))["status"] == "REJECTED"
    with pytest.raises(ValueError):
        validate_versioned_ready_report(load_versioned_ready_report(rejected))
    with pytest.raises(ValueError, match="không được tái sử dụng"):
        run(spark, es, tmp_path, "t1")


def test_bulk_failure_on_history_never_builds_current(spark, tmp_path):
    es = seeded()
    es.fail_next["analytics_growth"] = 3
    with pytest.raises(BulkOperationError):
        run(spark, es, tmp_path, "t1")
    assert not es.index_exists("analytics_growth_current-vt1")
    assert list(tmp_path.iterdir()) == []


def test_missing_template_refuses_before_writing(spark, tmp_path):
    es = seeded(templates=False)
    with pytest.raises(RuntimeError, match="template"):
        run(spark, es, tmp_path, "t1")
    assert es.bulk_calls == [] and not es.index_exists("analytics_growth_current-vt1")


def test_broken_source_stops_before_any_write(spark, tmp_path):
    es = seeded()
    doc = next(iter(es.indices[MOVIE_SRC].values()))
    es.indices[MOVIE_SRC]["extra"] = {**doc, "window_start": "2018-09-20T09:11:00Z", "window_end": "2018-09-20T09:21:00Z"}
    with pytest.raises(ValueError, match="misaligned"):
        run(spark, es, tmp_path, "t1")
    assert es.bulk_calls == []


def test_dev_sources_cannot_create_canonical_ready_report(spark, tmp_path):
    es = seeded()
    with pytest.raises(ValueError, match="Source dev_"):
        run_pipeline(spark=spark, client=es, movie_index="dev_p4_movie_realtime_stats", genre_index=GENRE_SRC,
                     reference=REFERENCE_SAMPLE, complete_through=BOUNDARY,
                     complete_basis="fixture_declared_watermark", version="t1", report_dir=tmp_path)
    assert es.bulk_calls == []


def test_dry_run_and_history_only_modes(spark, tmp_path):
    es = seeded()
    assert run(spark, es, tmp_path, "t1", dry_run=True)["status"] == "DRY_RUN"
    assert es.bulk_calls == [] and list(tmp_path.iterdir()) == []
    assert run(spark, es, tmp_path, "t2", history_only=True)["status"] == "HISTORY_ONLY"
    assert es.bulk_calls == ["analytics_growth"] and not es.index_exists("analytics_growth_current-vt2")


def test_boundary_without_complete_window_fails_without_writing(spark, tmp_path):
    es = seeded()
    with pytest.raises(ValueError, match="1h"):
        run(spark, es, tmp_path, "t1", complete_through="2018-09-20T09:30:00Z")
    assert es.bulk_calls == []
