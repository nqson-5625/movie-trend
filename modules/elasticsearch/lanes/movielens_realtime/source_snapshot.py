"""Snapshot output của Spark Streaming (Module 05) cho hai source MovieLens realtime — P4.1, K1 snapshot_pass.

Module 05 ghi movie_realtime_stats.jsonl / genre_realtime.jsonl khi replay MovieLens. Lệnh này:
  manifest  kiểm từng dòng như writer canonical và đối soát số với DATA_CONTRACT_Phase2 mục 2, rồi ghi
            manifest.json (sha256, số dòng, tổng theo size, khoảng thời gian, updated_at) vào thư mục snapshot.
  load      kiểm lại manifest + file, nạp lên ES với _id literal movieId|window_start|window_size (giống hệt
            concat_ws của Spark Streaming, nên writer canonical ghi lại sau này chỉ upsert đúng các document đó),
            đọc lại ES đối chiếu số dòng/tổng theo size, rồi ghi báo cáo p4_source_<snapshot_id>.json.

Đây là snapshot_pass (contract mục 3, 10 G1B): chứng minh output một lần replay đúng và đủ. live_pass (restart,
replay lại, Bulk lỗi trên luồng Kafka thật) không được suy ra từ lệnh này.

Replay đã chạy hết (EOF) và mỗi size cộng đủ số rating của MovieLens, nên mọi cửa sổ đều complete:
source_complete_through = max(window_end), complete_basis = replay_eof. Job Spark SQL đọc hai giá trị này từ báo cáo.

    .venv/bin/python -m modules.elasticsearch.lanes.movielens_realtime.source_snapshot manifest \\
        data/local/spark_streaming/snapshot_id=20261112T061340Z
    .venv/bin/python -m modules.elasticsearch.lanes.movielens_realtime.source_snapshot load \\
        data/local/spark_streaming/snapshot_id=20261112T061340Z                 # ghi source canonical
    ... load <dir> --target-prefix dev_p4_ --replace                            # hoặc bản thử trong dev_p4_
"""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import sys
from collections import defaultdict
from datetime import datetime, timezone
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path
from typing import Any, Iterable

PROJECT_ROOT = Path(__file__).resolve().parents[4]
REPORTS_DIR = PROJECT_ROOT / "data/local/phase2/es_reports"
FAMILIES = {"movie_realtime_stats": "movieId", "genre_realtime": "genre"}
FIELDS = {"window_start", "window_end", "window_size", "interaction_count", "rating_count", "rating_sum",
          "avg_rating", "updated_at"}
WINDOW_SECONDS = {"10m": 600, "1h": 3600}
TS_FORMAT = "%Y-%m-%dT%H:%M:%SZ"
# DATA_CONTRACT_Phase2 mục 2: số dòng theo size và tổng mỗi size (rating / genre assignment) của replay thật.
CONTRACT_COUNTS = {
    "movie_realtime_stats": {"rows": {"10m": 100826, "1h": 100801}, "total_per_size": 100836},
    "genre_realtime": {"rows": {"10m": 77500, "1h": 50270}, "total_per_size": 274480},
}


def round_half_up(value: float, digits: int = 4) -> float:
    """Làm tròn như F.round của Spark (HALF_UP). round() của Python làm tròn về số chẵn: 2.53125 -> 2.5312."""
    return float(Decimal(repr(value)).quantize(Decimal(1).scaleb(-digits), rounding=ROUND_HALF_UP))


def parse_ts(text: str) -> datetime:
    return datetime.strptime(text, TS_FORMAT).replace(tzinfo=timezone.utc)


def read_jsonl(path: Path) -> list[dict]:
    with path.open(encoding="utf-8") as fh:
        return [json.loads(line) for line in fh if line.strip()]


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def doc_id(family: str, row: dict) -> str:
    """_id literal của Spark Streaming: concat_ws('|', key, window_start, window_size)."""
    return f"{row[FAMILIES[family]]}|{row['window_start']}|{row['window_size']}"


def profile(family: str, rows: Iterable[dict], max_errors: int = 20) -> dict[str, Any]:
    """Kiểm từng dòng như writer canonical và tính tổng theo size. Trả {'errors': [...], ...}."""
    key = FAMILIES[family]
    errors: list[str] = []
    seen: set[str] = set()
    per_size: dict[str, dict[str, float]] = defaultdict(lambda: {"rows": 0, "interaction_count": 0, "rating_sum": 0.0})
    starts, ends, updated = [], [], set()

    def err(msg: str) -> None:
        if len(errors) < max_errors:
            errors.append(msg)

    for i, r in enumerate(rows, start=1):
        if set(r) != FIELDS | {key}:
            err(f"dòng {i}: bộ field {sorted(r)} khác writer canonical")
            continue
        size = r["window_size"]
        if size not in WINDOW_SECONDS:
            err(f"dòng {i}: window_size {size!r} không hợp lệ")
            continue
        try:
            start, end = parse_ts(r["window_start"]), parse_ts(r["window_end"])
            parse_ts(r["updated_at"])
        except (TypeError, ValueError):
            err(f"dòng {i}: timestamp không đúng dạng {TS_FORMAT}")
            continue
        if int(start.timestamp()) % WINDOW_SECONDS[size] or (end - start).total_seconds() != WINDOW_SECONDS[size]:
            err(f"dòng {i}: cửa sổ {r['window_start']}..{r['window_end']} không align/không dài đúng {size}")
        count = r["interaction_count"]
        if not isinstance(count, int) or count < 1 or count != r["rating_count"]:
            err(f"dòng {i}: interaction_count/rating_count không hợp lệ")
        elif abs(r["avg_rating"] - round_half_up(r["rating_sum"] / r["rating_count"])) > 1e-9:
            err(f"dòng {i}: avg_rating khác round(rating_sum / rating_count, 4) HALF_UP")
        if r[key] is None or r[key] == "":
            err(f"dòng {i}: thiếu {key}")
        ident = doc_id(family, r)
        if ident in seen:
            err(f"dòng {i}: trùng grain {ident}")
        seen.add(ident)
        cell = per_size[size]
        cell["rows"] += 1
        cell["interaction_count"] += count if isinstance(count, int) else 0
        cell["rating_sum"] += float(r["rating_sum"])
        starts.append(r["window_start"])
        ends.append(r["window_end"])
        updated.add(r["updated_at"])

    sizes = {s: {"rows": int(v["rows"]), "interaction_count": int(v["interaction_count"]),
                 "rating_sum": round(v["rating_sum"], 4)} for s, v in sorted(per_size.items())}
    if set(sizes) != set(WINDOW_SECONDS):
        err(f"có size {sorted(sizes)}, cần đủ {sorted(WINDOW_SECONDS)}")
    elif sizes["10m"]["interaction_count"] != sizes["1h"]["interaction_count"] or not math.isclose(
            sizes["10m"]["rating_sum"], sizes["1h"]["rating_sum"], rel_tol=1e-9):
        err(f"tổng 10m {sizes['10m']} khác 1h {sizes['1h']}")
    return {
        "errors": errors,
        "rows": sum(v["rows"] for v in sizes.values()),
        "sizes": sizes,
        "window_start_min": min(starts) if starts else None,
        "window_end_max": max(ends) if ends else None,
        "updated_at_min": min(updated) if updated else None,
        "updated_at_max": max(updated) if updated else None,
    }


def contract_count_errors(family: str, prof: dict) -> list[str]:
    expected = CONTRACT_COUNTS[family]
    errors = []
    for size, rows in expected["rows"].items():
        got = prof["sizes"].get(size, {})
        if got.get("rows") != rows or got.get("interaction_count") != expected["total_per_size"]:
            errors.append(f"{family} {size}: {got.get('rows')} dòng / tổng {got.get('interaction_count')}, "
                          f"contract {rows} / {expected['total_per_size']}")
    return errors


def build_manifest(snapshot_dir: Path, check_contract_counts: bool = True) -> dict[str, Any]:
    """Manifest của thư mục snapshot; lỗi kiểm tra -> ValueError, không ghi gì."""
    files, errors = {}, []
    for family in FAMILIES:
        path = snapshot_dir / f"{family}.jsonl"
        if not path.is_file():
            raise ValueError(f"Thiếu {path}")
        prof = profile(family, read_jsonl(path))
        errors += [f"{family}: {e}" for e in prof.pop("errors")]
        if check_contract_counts:
            errors += contract_count_errors(family, prof)
        files[family] = {"file": path.name, "sha256": sha256_file(path), **prof}
    if errors:
        raise ValueError("Snapshot không hợp lệ: " + "; ".join(errors))
    # Matching the full contract counts proves this is the complete replay. A
    # smaller fixture cannot establish EOF or a complete event-time boundary.
    complete_through = max(f["window_end_max"] for f in files.values()) if check_contract_counts else None
    return {
        "snapshot_id": snapshot_dir.name.split("=", 1)[-1],
        "producer": "spark_streaming (Module 05), replay MovieLens",
        "status": "snapshot_pass" if check_contract_counts else "unverified_fixture",
        "live_pass": False,
        "complete_basis": "replay_eof" if check_contract_counts else None,
        "source_complete_through": complete_through,
        "contract_counts_checked": check_contract_counts,
        "files": files,
    }


def write_json(path: Path, payload: dict) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.tmp.{os.getpid()}")
    tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    os.replace(tmp, path)
    return path


def load_manifest(snapshot_dir: Path) -> dict[str, Any]:
    """Đọc manifest.json và chắc file chưa bị đổi kể từ lúc lập manifest (so sha256)."""
    manifest = json.loads((snapshot_dir / "manifest.json").read_text(encoding="utf-8"))
    for family, info in manifest["files"].items():
        if sha256_file(snapshot_dir / info["file"]) != info["sha256"]:
            raise ValueError(f"{info['file']} đã đổi sau khi lập manifest; chạy lại lệnh manifest")
    if manifest.get("contract_counts_checked") is True:
        if manifest.get("status") != "snapshot_pass" or manifest.get("complete_basis") != "replay_eof":
            raise ValueError("Manifest replay đầy đủ không có trạng thái snapshot_pass/replay_eof")
        verified = build_manifest(snapshot_dir, check_contract_counts=True)
        if manifest != verified:
            raise ValueError("Manifest không khớp snapshot đã đối soát; chạy lại lệnh manifest")
    elif (manifest.get("status") != "unverified_fixture" or manifest.get("complete_basis") is not None
          or manifest.get("source_complete_through") is not None):
        raise ValueError("Manifest chưa đối soát contract không được khai báo EOF hoặc mốc complete")
    return manifest


def es_totals(client: Any, index: str) -> dict[str, dict[str, float]]:
    resp = client.search(index, {"size": 0, "aggs": {"sizes": {"terms": {"field": "window_size", "size": 10},
                                                               "aggs": {"n": {"sum": {"field": "interaction_count"}},
                                                                        "s": {"sum": {"field": "rating_sum"}}}}}})
    return {b["key"]: {"rows": b["doc_count"], "interaction_count": int(b["n"]["value"]),
                       "rating_sum": round(b["s"]["value"], 4)} for b in resp["aggregations"]["sizes"]["buckets"]}


def load_snapshot(snapshot_dir: Path, client: Any, target_prefix: str = "", replace: bool = False,
                  batch_size: int = 2000) -> dict[str, Any]:
    """Nạp hai source lên ES và đối chiếu lại; trả nội dung báo cáo nguồn."""
    from modules.elasticsearch.lanes.movielens_realtime.load_fixtures import check_template
    manifest = load_manifest(snapshot_dir)
    if not target_prefix and manifest["status"] != "snapshot_pass":
        raise ValueError("Snapshot chưa đối soát contract chỉ được nạp vào dev_p4_, không nạp source canonical")
    indices = []
    for family, info in manifest["files"].items():
        index = f"{target_prefix}{family}"
        rows = read_jsonl(snapshot_dir / info["file"])
        records = [{**r, "_id": doc_id(family, r)} for r in rows]
        if replace:
            client.delete_index(index)
        check_template(client, index, FIELDS | {FAMILIES[family]})
        result = client.bulk_upsert(index, records, id_field="_id", batch_size=batch_size, refresh=False,
                                    raise_on_error=True)
        client.refresh(index)
        count = client.count(index)
        totals = es_totals(client, index)
        if count != info["rows"] or totals != info["sizes"]:
            raise RuntimeError(f"{index}: ES có {count} document {totals}, snapshot có {info['rows']} {info['sizes']}. "
                               "Index chứa document ngoài snapshot hoặc nạp thiếu.")
        print(f"[OK] {index}: {count} document, tổng theo size khớp snapshot")
        indices.append({"family": family, "index": index, "row_count": count, "sizes": totals,
                        "bulk_error_count": result.failed_count})
    return {
        "owner": "p4", "snapshot_id": manifest["snapshot_id"], "status": manifest["status"],
        "live_pass": False, "complete_basis": manifest["complete_basis"],
        "source_complete_through": manifest["source_complete_through"],
        "snapshot_dir": str(snapshot_dir), "indices": indices,
        "loaded_at": datetime.now(timezone.utc).strftime(TS_FORMAT),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Snapshot output Spark Streaming cho movielens_realtime (P4.1)")
    sub = parser.add_subparsers(dest="command", required=True)
    m = sub.add_parser("manifest", help="kiểm file + đối soát contract, ghi manifest.json")
    m.add_argument("snapshot_dir", type=Path)
    m.add_argument("--skip-contract-counts", action="store_true",
                   help="snapshot khác replay đầy đủ: không so với số của contract mục 2")
    ld = sub.add_parser("load", help="nạp snapshot lên ES và ghi báo cáo p4_source_<snapshot_id>.json")
    ld.add_argument("snapshot_dir", type=Path)
    ld.add_argument("--target-prefix", default="", choices=["", "dev_p4_"])
    ld.add_argument("--replace", action="store_true", help="chỉ với dev_p4_: xóa index trước khi nạp")
    args = parser.parse_args(argv)

    snapshot_dir = args.snapshot_dir.resolve()
    if args.command == "manifest":
        manifest = build_manifest(snapshot_dir, check_contract_counts=not args.skip_contract_counts)
        path = write_json(snapshot_dir / "manifest.json", manifest)
        for family, info in manifest["files"].items():
            print(f"[OK] {family}: {info['rows']} dòng {info['sizes']}")
        print(f"[OK] status={manifest['status']}, source_complete_through={manifest['source_complete_through']}; manifest: {path}")
        return 0

    if args.replace and not args.target_prefix:
        parser.error("--replace chỉ dùng cho --target-prefix dev_p4_; không xóa source canonical")
    from modules.elasticsearch.common.config.es_client import ESClient
    # Source canonical chỉ writer Spark Streaming được ghi (OWNER_WRITE_PATTERNS); lệnh này khôi phục chính output của
    # writer đó nên dùng owner spark_streaming. Bản thử dev_p4_ dùng owner p4.
    client = ESClient(owner="p4" if args.target_prefix else "spark_streaming")
    report = load_snapshot(snapshot_dir, client, args.target_prefix, args.replace)
    name = f"{'dev_' if args.target_prefix else ''}p4_source_{report['snapshot_id']}.json"
    print(f"[OK] Báo cáo nguồn: {write_json(REPORTS_DIR / name, report)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
