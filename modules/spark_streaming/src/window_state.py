"""
window_state.py - State bền vững cho nhánh movie-events của Module 05 (Phase 2: P4.2/P4.3, live_pass).

Trước đây tập event_id đã thấy và tổng cộng dồn của từng cửa sổ nằm trong RAM: restart thì mất, batch kế tiếp ghi đè
Elasticsearch bằng số nhỏ hơn (count giảm) và event trùng từ producer được cộng lại (count nhân).
DATA_CONTRACT_Phase2 mục 11.1 bước 1, 2, 5 và mục 12 bắt state phải phục hồi được qua restart.

Thiết kế (SQLite, một file, mỗi micro-batch là một transaction):
  - seen_events(event_id): dedup xuyên micro-batch và xuyên restart.
  - windows(kind, doc_id, doc): tổng tuyệt đối của mỗi cửa sổ movie/genre, cùng batch_id lần cuối chạm vào.
  - meta: last_batch_id (batch đã gộp vào state) và query_id của streaming query (gắn state với checkpoint).

Quy tắc chạy lại (Spark chỉ chạy lại batch CUỐI CÙNG chưa có commit, với đúng batch_id và dữ liệu cũ):
  - batch_id >  last_batch_id: batch mới -> gộp vào state rồi mới ghi ES.
  - batch_id == last_batch_id: state đã có batch này (lần trước ghi ES lỗi) -> không cộng lại, chỉ ghi lại ES
    các document batch đó chạm vào, bằng giá trị tuyệt đối trong state.
  - batch_id <  last_batch_id: checkpoint và state lệch nhau -> dừng, không đoán.
ES luôn nhận giá trị tuyệt đối theo _id nên ghi lại bao nhiêu lần cũng ra cùng kết quả.
"""

from __future__ import annotations

import json
import sqlite3
import threading
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Sequence

KINDS = ("movie", "genre")
COUNT_FIELDS = ("interaction_count", "rating_count")
_SCHEMA = """
CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS seen_events(event_id TEXT PRIMARY KEY, batch_id INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS windows(
    kind TEXT NOT NULL,
    doc_id TEXT NOT NULL,
    doc TEXT NOT NULL,
    batch_id INTEGER NOT NULL,
    PRIMARY KEY (kind, doc_id)
);
CREATE INDEX IF NOT EXISTS windows_by_batch ON windows(batch_id);
"""


class StateMismatchError(RuntimeError):
    """State bền vững và checkpoint của Spark không cùng một lịch sử chạy."""


class _LockedConnection:
    """Bọc sqlite3.Connection: mọi lệnh đi qua một RLock (apply_batch giữ lock suốt transaction)."""

    def __init__(self, conn: sqlite3.Connection, lock: threading.RLock):
        self._conn, self._lock = conn, lock

    def execute(self, *args: Any) -> sqlite3.Cursor:
        with self._lock:
            return self._conn.execute(*args)

    def executemany(self, *args: Any) -> sqlite3.Cursor:
        with self._lock:
            return self._conn.executemany(*args)

    def executescript(self, script: str) -> sqlite3.Cursor:
        with self._lock:
            return self._conn.executescript(script)

    def close(self) -> None:
        with self._lock:
            self._conn.close()


def round_half_up(value: float, digits: int = 4) -> float:
    """Làm tròn giống F.round của Spark (HALF_UP); round() của Python làm tròn về số chẵn (2.53125 -> 2.5312)."""
    return float(Decimal(repr(value)).quantize(Decimal(1).scaleb(-digits), rounding=ROUND_HALF_UP))


def merge_doc(prev: Optional[Dict[str, Any]], delta: Dict[str, Any]) -> Dict[str, Any]:
    """Cộng phần mới của một micro-batch vào tổng tuyệt đối của cửa sổ (cùng doc_id)."""
    if prev is None:
        return dict(delta)
    merged = dict(prev)
    for field in COUNT_FIELDS:
        merged[field] = int(prev[field]) + int(delta[field])
    merged["rating_sum"] = round_half_up(float(prev["rating_sum"]) + float(delta["rating_sum"]))
    merged["avg_rating"] = round_half_up(merged["rating_sum"] / merged["rating_count"])
    merged["updated_at"] = delta["updated_at"]
    return merged


class MovieWindowStateStore:
    def __init__(self, path: Path | str):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        # foreachBatch chạy trên thread callback của py4j, khác thread tạo store; micro-batch của một query luôn tuần tự
        # nên cho phép đổi thread, còn lock bảo đảm không có hai thread dùng connection cùng lúc.
        self._lock = threading.RLock()
        self._conn = _LockedConnection(sqlite3.connect(str(self.path), isolation_level=None,
                                                       check_same_thread=False), self._lock)
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=FULL")
        self._conn.executescript(_SCHEMA)

    def close(self) -> None:
        self._conn.close()

    # ---- meta ----
    def _meta(self, key: str) -> Optional[str]:
        row = self._conn.execute("SELECT value FROM meta WHERE key = ?", (key,)).fetchone()
        return row[0] if row else None

    @property
    def last_batch_id(self) -> int:
        value = self._meta("last_batch_id")
        return int(value) if value is not None else -1

    @property
    def query_id(self) -> Optional[str]:
        return self._meta("query_id")

    def has_state(self) -> bool:
        return self.last_batch_id >= 0

    def bind_query(self, query_id: str) -> None:
        """Gắn state với id của streaming query (id này nằm trong checkpoint, giữ nguyên qua restart)."""
        current = self.query_id
        if current is None:
            if self.has_state():
                raise StateMismatchError(
                    f"{self.path} đã có state tới batch {self.last_batch_id} nhưng checkpoint là query mới {query_id}. "
                    "Checkpoint bị xóa/đổi: dùng lại checkpoint cũ hoặc xóa cả state lẫn source rồi replay lại.")
            self._conn.execute("INSERT INTO meta(key, value) VALUES ('query_id', ?)", (query_id,))
        elif current != query_id:
            raise StateMismatchError(
                f"{self.path} thuộc query {current}, checkpoint hiện tại là query {query_id}.")

    # ---- dedup ----
    def unseen(self, event_ids: Iterable[str], chunk: int = 500) -> List[str]:
        """Các event_id chưa từng được gộp vào state (giữ thứ tự, bỏ trùng trong danh sách)."""
        ids = list(dict.fromkeys(event_ids))
        seen: set[str] = set()
        for start in range(0, len(ids), chunk):
            part = ids[start:start + chunk]
            marks = ",".join("?" * len(part))
            seen.update(r[0] for r in self._conn.execute(
                f"SELECT event_id FROM seen_events WHERE event_id IN ({marks})", part))
        return [i for i in ids if i not in seen]

    # ---- batch ----
    def apply_batch(self, batch_id: int, event_ids: Sequence[str],
                    rows: Dict[str, Sequence[Dict[str, Any]]]) -> Dict[str, List[Dict[str, Any]]]:
        """Gộp một micro-batch mới vào state trong MỘT transaction; trả document tuyệt đối batch này chạm vào."""
        if batch_id <= self.last_batch_id:
            raise StateMismatchError(f"batch {batch_id} không mới hơn last_batch_id={self.last_batch_id}")
        unknown = set(rows) - set(KINDS)
        if unknown:
            raise ValueError(f"kind không hợp lệ: {sorted(unknown)}")
        touched: Dict[str, Dict[str, Dict[str, Any]]] = {k: {} for k in KINDS}
        with self._lock:
            return self._apply_locked(batch_id, event_ids, rows, touched)

    def _apply_locked(self, batch_id: int, event_ids: Sequence[str], rows: Dict[str, Sequence[Dict[str, Any]]],
                      touched: Dict[str, Dict[str, Dict[str, Any]]]) -> Dict[str, List[Dict[str, Any]]]:
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            self._conn.executemany("INSERT INTO seen_events(event_id, batch_id) VALUES (?, ?)",
                                   [(i, batch_id) for i in event_ids])
            for kind in KINDS:
                for delta in rows.get(kind, ()):
                    doc_id = str(delta["doc_id"])
                    prev = touched[kind].get(doc_id)
                    if prev is None:
                        stored = self._conn.execute("SELECT doc FROM windows WHERE kind = ? AND doc_id = ?",
                                                    (kind, doc_id)).fetchone()
                        prev = json.loads(stored[0]) if stored else None
                    touched[kind][doc_id] = merge_doc(prev, delta)
                self._conn.executemany(
                    "INSERT INTO windows(kind, doc_id, doc, batch_id) VALUES (?, ?, ?, ?) "
                    "ON CONFLICT(kind, doc_id) DO UPDATE SET doc = excluded.doc, batch_id = excluded.batch_id",
                    [(kind, d, json.dumps(doc, ensure_ascii=False, sort_keys=True), batch_id)
                     for d, doc in touched[kind].items()])
            self._conn.execute(
                "INSERT INTO meta(key, value) VALUES ('last_batch_id', ?) "
                "ON CONFLICT(key) DO UPDATE SET value = excluded.value", (str(batch_id),))
            self._conn.execute("COMMIT")
        except Exception:
            self._conn.execute("ROLLBACK")
            raise
        return {k: list(v.values()) for k, v in touched.items()}

    def docs_of_batch(self, batch_id: int) -> Dict[str, List[Dict[str, Any]]]:
        """Document tuyệt đối mà batch_id là lần chạm cuối (dùng khi Spark chạy lại batch cuối)."""
        out: Dict[str, List[Dict[str, Any]]] = {k: [] for k in KINDS}
        for kind, doc in self._conn.execute("SELECT kind, doc FROM windows WHERE batch_id = ? ORDER BY doc_id",
                                            (batch_id,)):
            out[kind].append(json.loads(doc))
        return out

    def all_docs(self, kind: str) -> List[Dict[str, Any]]:
        return [json.loads(r[0]) for r in self._conn.execute(
            "SELECT doc FROM windows WHERE kind = ? ORDER BY doc_id", (kind,))]

    def stats(self) -> Dict[str, int]:
        q = self._conn.execute
        return {"last_batch_id": self.last_batch_id,
                "seen_events": q("SELECT COUNT(*) FROM seen_events").fetchone()[0],
                **{f"{k}_windows": q("SELECT COUNT(*) FROM windows WHERE kind = ?", (k,)).fetchone()[0]
                   for k in KINDS}}
