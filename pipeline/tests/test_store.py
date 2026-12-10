"""合并逻辑：已有文件 + 暂存批次 → 去重覆盖后的分区文件。"""
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from tsdb import config, runner, store


@pytest.fixture
def wh(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "WH", tmp_path / "wh")
    monkeypatch.setattr(config, "STAGING", tmp_path / "wh" / "_staging")
    monkeypatch.setattr(config, "TMP", tmp_path / "tmp")
    (tmp_path / "tmp").mkdir()
    return tmp_path


def stage(name, rows, n):
    d = config.STAGING / name / "2026__2026-12"
    d.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(rows), d / f"b{n:03d}.parquet")


def read(name):
    return pq.read_table(store.target_path(name, "2026/2026-12")).to_pylist()


def test_key_mode_overwrites_and_keeps_rest(wh):
    name = "x/min1"
    stage(name, [{"ts_code": "A", "t": 1, "v": 1.0}, {"ts_code": "A", "t": 2, "v": 2.0},
                 {"ts_code": "B", "t": 1, "v": 3.0}], 0)
    store.compact(name, ["ts_code", "t"], ["ts_code", "t"], "key")
    # 第二轮：覆盖 A/2，新增 A/3，且后一批覆盖前一批；带一列新字段
    stage(name, [{"ts_code": "A", "t": 2, "v": 20.0, "w": 1.0}, {"ts_code": "A", "t": 3, "v": 30.0, "w": 1.0}], 1)
    stage(name, [{"ts_code": "A", "t": 3, "v": 31.0, "w": 2.0}], 2)
    store.compact(name, ["ts_code", "t"], ["ts_code", "t"], "key")
    assert read(name) == [
        {"ts_code": "A", "t": 1, "v": 1.0, "w": None},
        {"ts_code": "A", "t": 2, "v": 20.0, "w": 1.0},
        {"ts_code": "A", "t": 3, "v": 31.0, "w": 2.0},
        {"ts_code": "B", "t": 1, "v": 3.0, "w": None},
    ]
    assert not (config.STAGING / name / "2026__2026-12").exists()


def test_replace_unit_replaces_whole_group_and_drops_exact_dupes(wh):
    name = "x/daily"
    stage(name, [{"d": 1, "c": "A", "v": 1.0}, {"d": 1, "c": "B", "v": 2.0}, {"d": 2, "c": "A", "v": 3.0}], 0)
    store.compact(name, ["d"], ["d", "c"])
    # d=1 整组被新一批替换（B 消失），新批次里的整行重复只留一行
    stage(name, [{"d": 1, "c": "A", "v": 9.0}, {"d": 1, "c": "A", "v": 9.0}], 1)
    store.compact(name, ["d"], ["d", "c"])
    assert read(name) == [{"d": 1, "c": "A", "v": 9.0}, {"d": 2, "c": "A", "v": 3.0}]


def test_null_unit_is_replaced_not_duplicated(wh):
    name = "x/k"
    stage(name, [{"k": None, "v": 1.0}, {"k": "a", "v": 2.0}], 0)
    store.compact(name, ["k"], ["k"], "key")
    stage(name, [{"k": None, "v": 5.0}], 1)
    store.compact(name, ["k"], ["k"], "key")
    assert sorted(read(name), key=lambda r: str(r["k"])) == [{"k": None, "v": 5.0}, {"k": "a", "v": 2.0}]


def test_factor_pivot_handles_huge_ints():
    df = pd.DataFrame({"ts_code": ["A", "A"], "trade_date": ["20261201"] * 2,
                       "factor_name": ["f1", "f2"], "factor_value": [2**70, 1.5]}, dtype=object)
    df["factor_value"] = pd.to_numeric(df["factor_value"], errors="coerce").astype("float64")
    t = store.to_table(df.pivot_table(index=["ts_code", "trade_date"], columns="factor_name",
                                      values="factor_value", aggfunc="last").reset_index().rename_axis(None, axis=1))
    assert t.schema.field("f1").type == pa.float64()


def test_chunked_merge_matches_single_pass(wh, monkeypatch):
    import random
    rnd = random.Random(1)
    codes = [f"{i:06d}.SZ" for i in range(40)]
    first = [{"ts_code": c, "t": t, "v": rnd.random()} for c in codes for t in range(30)]
    second = [{"ts_code": c, "t": t, "v": rnd.random()} for c in codes[5:] for t in range(20, 40)]
    third = [{"ts_code": c, "t": t, "v": rnd.random()} for c in codes[10:20] for t in range(25, 45)]
    first.append({"ts_code": None, "t": 1, "v": 0.5})

    def run(chunk_rows, sub):
        monkeypatch.setattr(config, "WH", wh / sub)
        monkeypatch.setattr(config, "STAGING", wh / sub / "_staging")
        monkeypatch.setattr(store, "CHUNK_ROWS", chunk_rows)
        stage("x/m", first, 0)
        store.compact("x/m", ["ts_code", "t"], ["ts_code", "t"], "key")
        stage("x/m", second, 1)
        stage("x/m", third, 2)
        store.compact("x/m", ["ts_code", "t"], ["ts_code", "t"], "key")
        return read("x/m")

    single, chunked = run(10**9, "a"), run(150, "b")
    assert chunked == single
    assert len(single) == 40 * 40 - 5 * 10 + 10 * 5 + 1
    assert not list((wh / "b" / "x" / "m" / "2026").glob("*.tmp*"))
