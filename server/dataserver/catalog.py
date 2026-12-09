"""数据集目录。

来源：
1. pipeline/tsdb/datasets.py 的 Spec：数据集名、分区方式、日期列、排序键（不重复维护）
2. catalog/*.yaml：标题、字段中文说明与单位、访问级别、备注（人写 / agent 补）
3. 扫描 Parquet footer：实际字段、文件列表、行数、大小、覆盖区间（不读数据本身）

结果缓存为 DATA_DIR/catalog.json；web 与 worker 两个进程都按 mtime 自动重载。
"""
import importlib.util
import json
import os
import threading
import time
from pathlib import Path

import duckdb
import yaml

from . import config

MARKETS = {
    "cn_stock": "A股",
    "cn_index": "指数",
    "cn_etf": "基金 / ETF",
    "futures": "期货",
    "options": "期权",
    "bond": "债券",
    "hk": "港股",
    "us": "美股",
    "fx": "外汇",
    "spot": "现货",
    "meta": "基础与日历",
}


def sort_key(ds: dict):
    """目录展示顺序：按 MARKETS 的顺序分组，组内按名称。"""
    order = list(MARKETS)
    m = ds["market"]
    return (order.index(m) if m in order else len(order), ds["name"])


def q_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def q_str(s: str) -> str:
    return "'" + s.replace("'", "''") + "'"


def sql_list(paths) -> str:
    return "[" + ", ".join(q_str(str(p)) for p in paths) + "]"


def load_specs():
    spec = importlib.util.spec_from_file_location("_pipeline_datasets", config.PIPELINE_DATASETS)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod.SPECS


def load_yaml() -> dict:
    out: dict = {}
    if config.CATALOG_DIR.is_dir():
        for f in sorted(config.CATALOG_DIR.glob("*.yaml")):
            if f.name.startswith("._"):
                continue
            data = yaml.safe_load(f.read_text(encoding="utf-8")) or {}
            for k, v in data.items():
                if k == "_fields":
                    out.setdefault("_fields", {}).update(v or {})
                else:
                    out[k] = v or {}
    return out


def _files(spec) -> list[Path]:
    wh = config.WAREHOUSE
    if spec.partition == "none":
        p = wh / f"{spec.name}.parquet"
        return [p] if p.is_file() else []
    base = wh / spec.name
    if not base.is_dir():
        return []
    pattern = "*.parquet" if spec.partition == "year" else "*/*.parquet"
    return sorted(p for p in base.glob(pattern) if not p.name.startswith("._"))


def _part(spec, path: Path) -> str | None:
    # 年分区 2026.parquet → "2026"；月分区 2026/2026-01.parquet → "2026-01"
    return None if spec.partition == "none" else path.stem


def _date_range(con, files: list[Path], col: str):
    """优先用 Parquet 行组统计（只读 footer），没有统计时再扫列。"""
    lo = hi = None
    for f, agg in ((files[0], "min"), (files[-1], "max")):
        stat = "stats_min" if agg == "min" else "stats_max"
        v = con.execute(
            f"SELECT {agg}({stat}) FROM parquet_metadata({q_str(str(f))}) WHERE path_in_schema = ?", [col]
        ).fetchone()[0]
        if v is None:
            v = con.execute(f"SELECT {agg}({q_ident(col)}) FROM read_parquet({q_str(str(f))})").fetchone()[0]
        v = None if v is None else str(v)[:10]
        if agg == "min":
            lo = v
        else:
            hi = v
    return lo, hi


def default_level(spec) -> str:
    return "premium" if spec.kind == "by_code" and spec.freq else "basic"


def build() -> dict:
    specs = load_specs()
    meta_all = load_yaml()
    common = meta_all.get("_fields", {})
    con = duckdb.connect()
    datasets = {}
    for spec in specs:
        files = _files(spec)
        if not files:
            continue
        meta = meta_all.get(spec.name, {})
        stats = con.execute(
            f"SELECT file_name, num_rows FROM parquet_file_metadata({sql_list(files)})"
        ).fetchall()
        rows_by_file = {str(Path(f)): int(n) for f, n in stats}
        schema = con.execute(f"DESCRIBE SELECT * FROM read_parquet({q_str(str(files[-1]))})").fetchall()
        colnames = [c[0] for c in schema]

        date_col = meta.get("date_col") or (spec.date_col if spec.date_col in colnames else None)
        if date_col not in colnames:
            date_col = None
        code_col = meta.get("code_col", "ts_code" if "ts_code" in colnames else None)
        if code_col not in colnames:
            code_col = None
        start = end = None
        if date_col:
            start, end = _date_range(con, files, date_col)

        fdesc = meta.get("fields") or {}
        columns = []
        for name, typ, *_ in schema:
            d = fdesc.get(name) or common.get(name) or {}
            if isinstance(d, str):
                d = {"desc": d}
            columns.append({"name": name, "type": typ, "desc": d.get("desc", ""), "unit": d.get("unit", "")})

        flist = []
        for f in files:
            st = f.stat()
            flist.append({"path": str(f.relative_to(config.WAREHOUSE)), "part": _part(spec, f),
                          "rows": rows_by_file.get(str(f), 0), "bytes": st.st_size, "mtime": st.st_mtime})
        market = spec.name.split("/")[0]
        datasets[spec.name] = {
            "name": spec.name,
            "title": meta.get("title") or spec.note or spec.api,
            "market": market,
            "market_title": MARKETS.get(market, market),
            "api": spec.api,
            "doc": meta.get("doc", ""),
            "kind": spec.kind,
            "freq": spec.freq,
            "partition": spec.partition,
            "level": meta.get("level") or default_level(spec),
            "date_col": date_col,
            "code_col": code_col,
            "sort": [c for c in spec.sort if c in colnames],
            "columns": columns,
            "missing_desc": [c["name"] for c in columns if not c["desc"]],
            "notes": meta.get("notes", ""),
            "files": flist,
            "rows": sum(f["rows"] for f in flist),
            "bytes": sum(f["bytes"] for f in flist),
            "start": start,
            "end": end,
            "updated": max(f["mtime"] for f in flist),
        }
    con.close()
    return {"built_at": time.time(), "warehouse": str(config.WAREHOUSE), "datasets": datasets}


def save(cat: dict) -> None:
    config.ensure_dirs()
    tmp = config.CATALOG_CACHE.with_suffix(".tmp")
    tmp.write_text(json.dumps(cat, ensure_ascii=False))
    os.replace(tmp, config.CATALOG_CACHE)


class Catalog:
    """按 catalog.json 的 mtime 懒加载；缺失时现场扫描生成。"""

    def __init__(self):
        self._data = None
        self._mtime = None
        self._lock = threading.Lock()

    def refresh(self) -> dict:
        with self._lock:
            cat = build()
            save(cat)
            self._data, self._mtime = cat, config.CATALOG_CACHE.stat().st_mtime
            return cat

    def current(self) -> dict:
        p = config.CATALOG_CACHE
        if not p.exists():
            return self.refresh()
        m = p.stat().st_mtime
        if m != self._mtime:
            with self._lock:
                self._data, self._mtime = json.loads(p.read_text()), m
        return self._data

    @property
    def datasets(self) -> dict:
        return self.current()["datasets"]

    def get(self, name: str) -> dict | None:
        return self.datasets.get(name)


CATALOG = Catalog()
