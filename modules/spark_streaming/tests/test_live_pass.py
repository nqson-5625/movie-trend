"""P4.2/P4.3 (Phase 2, live_pass): nhánh movie-events phải giữ đúng count qua restart, replay và Bulk lỗi.

DATA_CONTRACT_Phase2 mục 11.1 bước 1, 2, 5 và mục 12; Kickoff P4.2 "Snapshot pass tách live/restart pass", P4.3 "Hai
micro-batch trước/sau restart không giảm/nhân count". Test dùng nguồn stream file (mỗi file một micro-batch, checkpoint
thật của Spark) thay cho Kafka để chạy offline; luồng Kafka thật nằm ở test_kafka_integration.py.
Kỳ vọng luôn tính bằng batch Spark trên tập event duy nhất, không dùng lại code đang được kiểm.
    .venv/bin/python -m pytest modules/spark_streaming/tests/test_live_pass.py -q
"""
from __future__ import annotations

import json
import shutil
from pathlib import Path

import pytest
import requests

from modules.elasticsearch.common.config.es_client import BulkItemError, BulkOperationError, BulkResult

from ..src import es_sink
from ..src.es_sink import bulk_upsert_elasticsearch
from ..src.streaming_job import (
    create_spark_session,
    ensure_state_matches_checkpoint,
    make_movie_batch_processor,
)
from ..src.transforms import (
    compute_genre_realtime,
    compute_movie_realtime_stats,
    load_canonical_reference,
    parse_and_validate_movie_events,
)
from ..src.window_state import MovieWindowStateStore, StateMismatchError, merge_doc, round_half_up

PROJECT_ROOT = Path(__file__).resolve().parents[3]
REFERENCE = PROJECT_ROOT / "contracts/samples/movie-reference.sample.tsv"
SUM_FIELDS = ("interaction_count", "rating_count")


@pytest.fixture(scope="module")
def spark():
    session = create_spark_session(app_name="test-module05-live-pass", master="local[2]")
    yield session
    session.stop()


@pytest.fixture(scope="module")
def ref_df(spark):
    return load_canonical_reference(spark, str(REFERENCE)).cache()


def event(n: int, movie_id: int, rating: float, t: str) -> str:
    return json.dumps({"schema_version": "1.0", "event_id": f"{n:064x}", "source": "movielens", "userId": n,
                       "movieId": movie_id, "rating": rating, "event_time": t,
                       "ingest_time": "2026-11-30T00:00:00Z"})


# Ba "lô" event như producer gửi tới trong ba micro-batch. Cùng cửa sổ giữa các lô để kiểm cộng dồn; lô 3 có event
# trùng của lô 1 (producer gửi lại) và một event trùng ngay trong lô.
BATCHES = [
    [event(1, 22, 4.0, "2018-09-20T10:01:00Z"), event(2, 22, 5.0, "2018-09-20T10:05:00Z"),
     event(3, 150, 3.0, "2018-09-20T10:15:00Z")],
    [event(4, 22, 3.0, "2018-09-20T10:08:00Z"), event(5, 161, 4.5, "2018-09-20T10:40:00Z"),
     event(6, 999001, 2.0, "2018-09-20T10:41:00Z")],
    [event(1, 22, 4.0, "2018-09-20T10:01:00Z"), event(7, 150, 1.5, "2018-09-20T10:55:00Z"),
     event(7, 150, 1.5, "2018-09-20T10:55:00Z"), "{not json"],
]


class FakeES:
    """Sink giả: lưu document tuyệt đối theo (index, doc_id); có thể gài lỗi ở lần gọi thứ N."""

    def __init__(self, fail_on_calls: set[int] | None = None):
        self.docs: dict[tuple[str, str], dict] = {}
        self.calls = 0
        self.fail_on_calls = fail_on_calls or set()
        self.history: list[tuple[str, str, int]] = []  # (index, doc_id, interaction_count) theo thứ tự ghi

    def __call__(self, index: str, docs: list[dict]) -> int:
        self.calls += 1
        if self.calls in self.fail_on_calls:
            raise BulkOperationError(BulkResult(index, len(docs), 0, len(docs),
                                                [BulkItemError(index, "x", 503, "unavailable", "injected")]))
        for d in docs:
            self.docs[(index, d["doc_id"])] = dict(d)
            self.history.append((index, d["doc_id"], d["interaction_count"]))
        return len(docs)


def expected(spark, ref_df, batches: list[list[str]]) -> dict[tuple[str, str], dict]:
    """Batch Spark một lần trên toàn bộ event (dedup event_id) = kết quả đúng sau mọi micro-batch."""
    lines = [line for b in batches for line in b]
    valid, _ = parse_and_validate_movie_events(spark.createDataFrame([(x,) for x in lines], ["value"]))
    out = {}
    for win in ("10m", "1h"):
        for r in compute_movie_realtime_stats(valid, win).collect():
            out[("movie_realtime_stats", r["doc_id"])] = r.asDict()
        g, _ = compute_genre_realtime(valid, ref_df, win)
        for r in g.collect():
            out[("genre_realtime", r["doc_id"])] = r.asDict()
    return out


def assert_same_counts(got: dict, want: dict) -> None:
    assert set(got) == set(want)
    for key, doc in want.items():
        assert tuple(got[key][f] for f in SUM_FIELDS) == tuple(doc[f] for f in SUM_FIELDS), key
        assert got[key]["rating_sum"] == pytest.approx(doc["rating_sum"]), key
        assert got[key]["avg_rating"] == pytest.approx(doc["avg_rating"]), key


class Stream:
    """Một streaming query trên thư mục file: mỗi file là một micro-batch; checkpoint + state dùng lại qua restart."""

    def __init__(self, tmp: Path):
        self.src, self.ckpt, self.state = tmp / "src", tmp / "ckpt", tmp / "state.sqlite3"
        self.src.mkdir()
        self.files = 0

    def add(self, lines: list[str]) -> None:
        self.files += 1
        (self.src / f"batch-{self.files:03d}.jsonl").write_text("\n".join(lines) + "\n", encoding="utf-8")

    def run(self, spark, ref_df, sink) -> MovieWindowStateStore:
        """Chạy tới hết file hiện có (availableNow) rồi dừng; mỗi lần run là một lần "restart" với store mở lại."""
        store = MovieWindowStateStore(self.state)
        try:
            ensure_state_matches_checkpoint(store, str(self.ckpt))
            query = (spark.readStream.option("maxFilesPerTrigger", 1).text(str(self.src))
                     .writeStream.foreachBatch(make_movie_batch_processor(ref_df, store, sink))
                     .option("checkpointLocation", str(self.ckpt)).trigger(availableNow=True).start())
            store.bind_query(str(query.id))
            query.awaitTermination()
            return store
        finally:
            store.close()


def test_counts_survive_restart_and_duplicates(spark, ref_df, tmp_path):
    """Batch 1 -> restart -> batch 2, 3 (có event trùng xuyên restart): ES = kết quả đúng, không giảm, không nhân."""
    stream, es = Stream(tmp_path), FakeES()
    stream.add(BATCHES[0])
    stream.run(spark, ref_df, es)
    before = {k: v["interaction_count"] for k, v in es.docs.items()}
    for lines in BATCHES[1:]:
        stream.add(lines)
    stream.run(spark, ref_df, es)  # restart: SparkSession cũ, query mới, store mở lại từ file
    assert_same_counts(es.docs, expected(spark, ref_df, BATCHES))
    assert all(es.docs[k]["interaction_count"] >= n for k, n in before.items()), "count không được giảm sau restart"
    store = MovieWindowStateStore(stream.state)
    assert store.stats()["seen_events"] == 7 and store.last_batch_id == 2
    store.close()


def test_without_durable_state_restart_would_lose_counts(spark, ref_df, tmp_path):
    """Đối chứng lỗi cũ: mất state (RAM) mà checkpoint còn -> từ chối chạy thay vì ghi đè ES bằng số nhỏ hơn."""
    stream, es = Stream(tmp_path), FakeES()
    stream.add(BATCHES[0])
    stream.run(spark, ref_df, es)
    stream.state.unlink()
    for suffix in ("-wal", "-shm"):
        Path(f"{stream.state}{suffix}").unlink(missing_ok=True)
    stream.add(BATCHES[1])
    with pytest.raises(StateMismatchError, match="state bị mất"):
        stream.run(spark, ref_df, es)


def test_checkpoint_reset_with_old_state_is_refused(spark, ref_df, tmp_path):
    stream, es = Stream(tmp_path), FakeES()
    stream.add(BATCHES[0])
    stream.run(spark, ref_df, es)
    shutil.rmtree(stream.ckpt)
    with pytest.raises(StateMismatchError, match="trống"):
        stream.run(spark, ref_df, es)


@pytest.mark.parametrize("fail_call", [3, 4], ids=["fail-movie-sink", "fail-genre-sink"])
def test_bulk_failure_fails_batch_and_replay_does_not_double_count(spark, ref_df, tmp_path, fail_call):
    """Batch 2 ghi ES lỗi (sau khi state đã gộp batch 2) -> query fail, Spark không commit batch 2.
    Restart -> Spark chạy lại batch 2 -> chỉ ghi lại giá trị tuyệt đối, không cộng batch 2 hai lần."""
    stream = Stream(tmp_path)
    for lines in BATCHES[:2]:
        stream.add(lines)
    failing = FakeES(fail_on_calls={fail_call})  # mỗi batch gọi sink 2 lần: movie rồi genre
    with pytest.raises(Exception, match="injected|BulkOperationError|Bulk"):
        stream.run(spark, ref_df, failing)
    store = MovieWindowStateStore(stream.state)
    assert store.last_batch_id == 1, "state đã gộp batch lỗi trước khi ghi ES"
    store.close()
    assert not (stream.ckpt / "commits" / "1").exists(), "batch lỗi không được commit"
    stream.run(spark, ref_df, failing)  # sink giờ chạy bình thường (lỗi chỉ gài một lần)
    assert_same_counts(failing.docs, expected(spark, ref_df, BATCHES[:2]))
    assert (stream.ckpt / "commits" / "1").exists()


def test_replayed_batch_rewrites_only_absolute_values(spark, ref_df, tmp_path):
    """Lần chạy lại batch đã có trong state ghi đúng các document của batch đó với cùng giá trị (idempotent)."""
    stream = Stream(tmp_path)
    stream.add(BATCHES[0])
    es = FakeES(fail_on_calls={2})
    with pytest.raises(Exception):
        stream.run(spark, ref_df, es)
    first = {k: dict(v) for k, v in es.docs.items()}  # movie đã ghi, genre lỗi
    stream.run(spark, ref_df, es)
    for key, doc in first.items():
        assert es.docs[key]["interaction_count"] == doc["interaction_count"]
    assert_same_counts(es.docs, expected(spark, ref_df, BATCHES[:1]))


# ---------------- window_state ----------------

def test_store_merge_uses_spark_half_up_and_is_transactional(tmp_path):
    store = MovieWindowStateStore(tmp_path / "s.sqlite3")
    base = {"doc_id": "Drama|2018-09-20T10:00:00Z|1h", "window_start": "2018-09-20T10:00:00Z",
            "window_end": "2018-09-20T11:00:00Z", "window_size": "1h", "genre": "Drama",
            "updated_at": "2026-11-30T00:00:00Z"}
    store.apply_batch(0, ["a"], {"genre": [{**base, "interaction_count": 15, "rating_count": 15, "rating_sum": 38.0,
                                            "avg_rating": round_half_up(38.0 / 15)}]})
    touched = store.apply_batch(1, ["b"], {"genre": [{**base, "interaction_count": 1, "rating_count": 1,
                                                      "rating_sum": 2.5, "avg_rating": 2.5}]})
    doc = touched["genre"][0]
    assert (doc["interaction_count"], doc["rating_sum"], doc["avg_rating"]) == (16, 40.5, 2.5313), "40.5/16 HALF_UP"
    with pytest.raises(StateMismatchError):
        store.apply_batch(1, ["c"], {})
    with pytest.raises(Exception):  # event đã thấy -> PRIMARY KEY lỗi -> rollback cả batch
        store.apply_batch(2, ["a"], {"genre": [{**base, "interaction_count": 9, "rating_count": 9, "rating_sum": 9.0,
                                                "avg_rating": 1.0}]})
    assert store.last_batch_id == 1 and store.all_docs("genre")[0]["interaction_count"] == 16
    assert store.unseen(["a", "b", "z", "z"]) == ["z"]
    store.close()


def test_merge_doc_keeps_absolute_totals():
    prev = {"doc_id": "x", "interaction_count": 2, "rating_count": 2, "rating_sum": 9.0, "avg_rating": 4.5,
            "updated_at": "t1"}
    merged = merge_doc(prev, {"doc_id": "x", "interaction_count": 1, "rating_count": 1, "rating_sum": 3.0,
                              "avg_rating": 3.0, "updated_at": "t2"})
    assert (merged["interaction_count"], merged["rating_sum"], merged["avg_rating"], merged["updated_at"]) == (
        3, 12.0, 4.0, "t2")


# ---------------- es_sink strict (P4.2) ----------------

class _Client:
    def __init__(self, result=None, exc=None):
        self.result, self.exc = result, exc

    def bulk_upsert(self, **_kw):
        if self.exc:
            raise self.exc
        return self.result


def test_strict_sink_raises_on_bulk_item_failure():
    result = BulkResult("movie_realtime_stats", 2, 1, 1,
                        [BulkItemError("movie_realtime_stats", "22|x|1h", 400, "mapper_parsing_exception", "bad")])
    with pytest.raises(BulkOperationError):
        bulk_upsert_elasticsearch("http://es", "movie_realtime_stats", [{"doc_id": "a"}], client=_Client(result))


def test_strict_sink_raises_on_connection_error():
    with pytest.raises(requests.ConnectionError):
        bulk_upsert_elasticsearch("http://es", "movie_realtime_stats", [{"doc_id": "a"}],
                                  client=_Client(exc=requests.ConnectionError("refused")))


def test_strict_is_the_default():
    import inspect
    assert inspect.signature(es_sink.bulk_upsert_elasticsearch).parameters["strict"].default is True


def test_remote_checkpoint_without_local_state_volume_is_refused(tmp_path):
    """k8s: checkpoint HDFS + state trên đĩa container -> pod restart mất state mà checkpoint còn -> phải từ chối."""
    store = MovieWindowStateStore(tmp_path / "s.sqlite3")
    with pytest.raises(StateMismatchError, match="local"):
        ensure_state_matches_checkpoint(store, "hdfs://hdfs-namenode-svc:9000/checkpoint/spark/movie_events")
    store.close()
