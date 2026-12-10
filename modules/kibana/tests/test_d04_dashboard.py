"""Offline checks for D4 saved objects (DATA_CONTRACT_Phase2 mục 8, Kickoff 2.1).

Mỗi test khóa một lỗi đã gặp khi chạy D4 trên Kibana 8.15.3 với dữ liệu thật:
bảng ẩn dòng thiếu previous, history ghi cứng size/entity, control cho chọn hai size,
top 10 theo bảng chữ cái, bảng thiếu cột name.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from modules.kibana.shared.bootstrap import load_contract

NDJSON = Path(__file__).resolve().parents[1] / "saved_objects" / "MovieTrend_Kibana_8.15.3.ndjson"
DASHBOARD_ID = "mt-p2-8153-d4"
CURRENT_DV, HISTORY_DV = "dv_d4_growth_current", "dv_d4_growth_history"
RANK_TABLES = {"mt-p2-8153-d4-movies": "movie", "mt-p2-8153-d4-genres": "genre"}
HISTORY_LENS = "mt-p2-8153-d4-history"


def _objects() -> dict[str, dict[str, Any]]:
    lines = NDJSON.read_text(encoding="utf-8").splitlines()
    objects = [json.loads(line) for line in lines if line.strip()]
    return {o["id"]: o for o in objects if "id" in o}


OBJECTS = _objects()


def _dashboard() -> dict[str, Any]:
    return OBJECTS[DASHBOARD_ID]


def _panel_refs() -> dict[str, str]:
    return {r["name"]: r["id"] for r in _dashboard()["references"]}


def _d4_lens_ids() -> list[str]:
    return [i for n, i in _panel_refs().items() if n.startswith("panel_") and OBJECTS[i]["type"] == "lens"]


def _layer(lens: dict[str, Any]) -> dict[str, Any]:
    layers = lens["attributes"]["state"]["datasourceStates"]["formBased"]["layers"]
    assert len(layers) == 1
    return next(iter(layers.values()))


def _columns_by_field(lens: dict[str, Any]) -> dict[str, dict[str, Any]]:
    return {c.get("sourceField"): c for c in _layer(lens)["columns"].values()}


def _query(lens: dict[str, Any]) -> str:
    return lens["attributes"]["state"]["query"]["query"]


def _data_view_of(lens: dict[str, Any]) -> str:
    (ref,) = [r for r in lens["references"] if r["type"] == "index-pattern"]
    return ref["id"]


def _controls() -> dict[str, dict[str, Any]]:
    panels = json.loads(_dashboard()["attributes"]["controlGroupInput"]["panelsJSON"])
    return {p["explicitInput"]["fieldName"]: p["explicitInput"] for p in panels.values()}


def test_every_panel_reference_resolves_inside_the_bundle():
    dashboard = _dashboard()
    panels = json.loads(dashboard["attributes"]["panelsJSON"])
    refs = _panel_refs()
    for panel in panels:
        target = refs[panel["panelRefName"]]
        assert target in OBJECTS, f"{panel['panelIndex']} trỏ tới object không có trong NDJSON"
        assert OBJECTS[target]["type"] == panel["type"]
    for lens_id in _d4_lens_ids():
        assert _data_view_of(OBJECTS[lens_id]) in OBJECTS


def test_data_views_match_runtime_contract():
    views = load_contract()["data_views"]
    for dv in (CURRENT_DV, HISTORY_DV):
        attrs = OBJECTS[dv]["attributes"]
        assert attrs["title"] == views[dv]["alias"]
        assert attrs.get("timeFieldName") == views[dv]["time_field"]
    assert "timeFieldName" not in OBJECTS[CURRENT_DV]["attributes"], "current không được có time field"


def test_d4_dates_are_formatted_without_milliseconds():
    for dv, fields in ((CURRENT_DV, ("selected_window_start", "source_complete_through", "published_at")),
                       (HISTORY_DV, ("window_start",))):
        formats = json.loads(OBJECTS[dv]["attributes"]["fieldFormatMap"])
        for field in fields:
            assert formats[field]["id"] == "date"
            assert "SSS" not in formats[field]["params"]["pattern"]


def test_current_data_view_field_cache_has_id_and_name_fields():
    names = {f["name"] for f in json.loads(OBJECTS[CURRENT_DV]["attributes"]["fields"])}
    assert {"entity_key", "entity_name", "snapshot_version", "history_analytics_run_id"} <= names


def test_window_size_control_allows_exactly_one_size():
    size = _controls()["window_size"]
    assert size["title"] == "Window size"
    assert size["singleSelect"] is True
    assert len(size["selectedOptions"]) == 1
    refs = _panel_refs()
    for name, dv in refs.items():
        if name.startswith("controlGroup_"):
            assert dv == CURRENT_DV


def test_dashboard_time_range_is_absolute_not_relative():
    attrs = _dashboard()["attributes"]
    assert attrs["timeRestore"] is True
    for key in ("timeFrom", "timeTo"):
        assert "now" not in attrs[key], "replay không được dùng relative time như Last 15 minutes"


@pytest.mark.parametrize("lens_id,entity_type", RANK_TABLES.items())
def test_rank_table_keeps_rows_without_previous(lens_id, entity_type):
    lens = OBJECTS[lens_id]
    query = _query(lens)
    assert f'entity_type:"{entity_type}"' in query
    assert "previous_window_present" not in query, "dòng thiếu previous phải hiện với giá trị null, không bị lọc"
    assert _data_view_of(lens) == CURRENT_DV


@pytest.mark.parametrize("lens_id", RANK_TABLES)
def test_rank_table_has_id_name_size_present_and_raw_counts(lens_id):
    cols = _columns_by_field(OBJECTS[lens_id])
    for field in ("entity_key", "entity_name", "window_size", "previous_window_present"):
        assert cols[field]["operationType"] == "terms"
    for field in ("current_window_count", "previous_window_count", "trending_score"):
        assert cols[field]["isBucketed"] is False
        assert cols[field]["params"].get("emptyAsNull") is True, f"{field} null phải hiện là trống, không phải 0"


@pytest.mark.parametrize("lens_id", RANK_TABLES)
def test_rank_table_top10_is_ordered_by_score_not_alphabet(lens_id):
    lens = OBJECTS[lens_id]
    layer = _layer(lens)
    key = _columns_by_field(lens)["entity_key"]
    order = key["params"]["orderBy"]
    assert order["type"] == "column", "top values theo alphabet sẽ cắt mất entity score cao"
    assert layer["columns"][order["columnId"]]["sourceField"] == "trending_score"
    assert key["params"]["orderDirection"] == "desc"
    assert key["params"]["size"] == 10
    assert layer["columnOrder"][0] == next(c for c, v in layer["columns"].items() if v is key), \
        "entity_key phải là bucket ngoài cùng để top 10 tính theo entity"


def test_history_follows_controls_and_splits_series():
    lens = OBJECTS[HISTORY_LENS]
    query = _query(lens)
    assert "window_size" not in query and "entity_type" not in query, \
        "ghi cứng size/entity sẽ mâu thuẫn với control và làm biểu đồ rỗng"
    assert _data_view_of(lens) == HISTORY_DV
    cols = _columns_by_field(lens)
    assert cols["window_start"]["operationType"] == "date_histogram"
    split = cols["entity_type"]
    assert split["operationType"] == "terms" and split["params"]["secondaryFields"] == ["window_size"]


def test_current_lenses_read_only_current_data_view():
    for lens_id in _d4_lens_ids():
        if lens_id != HISTORY_LENS:
            assert _data_view_of(OBJECTS[lens_id]) == CURRENT_DV, lens_id


def test_dashboard_labels_replay_without_extra_snapshot_table():
    attrs = _dashboard()["attributes"]
    assert "replay" in attrs["description"].lower()
    assert "mt-p2-8153-d4-source" not in OBJECTS
    assert all(p["panelIndex"] != "p-d4-source" for p in json.loads(attrs["panelsJSON"]))


def test_kpis_match_other_dashboard_cards():
    panels = json.loads(_dashboard()["attributes"]["panelsJSON"])
    for suffix in ("window", "current", "previous", "published"):
        lens_id = f"mt-p2-8153-d4-{suffix}"
        lens = OBJECTS[lens_id]
        vis = lens["attributes"]["state"]["visualization"]
        assert "secondaryMetricAccessor" not in vis
        assert _layer(lens)["columnOrder"] == ["measure"]
        assert next(p for p in panels if p["panelIndex"] == f"p-d4-{suffix}")["gridData"]["h"] == 4
