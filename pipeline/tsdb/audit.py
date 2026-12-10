"""核对仓库：每个数据集的行数、日期范围、代码数、文件数、体积；以及按 (代码, 时间) 的重复行。"""
import sys
from pathlib import Path

import duckdb

from . import config

WH = config.WH


def datasets():
    """group/name.parquet 是快照；group/name/<年>[/<月>].parquet 是分区数据集。"""
    out = {}
    for p in sorted(WH.rglob("*.parquet")):
        if p.name.startswith("._") or "_staging" in p.parts or "_state" in p.parts:
            continue
        parts = p.relative_to(WH).parts
        key = "/".join(parts[:2]).removesuffix(".parquet")
        out.setdefault(key, []).append(p)
    return out


def main(only=None):
    con = duckdb.connect()
    con.execute("SET threads=8; SET memory_limit='16GB'; SET preserve_insertion_order=false")
    print(f"{'dataset':32} {'rows':>15} {'files':>6} {'GB':>7}  {'min':10}  {'max':10} {'codes':>7} {'dups':>8}")
    for ds, files in datasets().items():
        if only and not any(o in ds for o in only):
            continue
        fl = [str(f) for f in files]
        size = sum(f.stat().st_size for f in files) / 1e9
        cols = [r[0] for r in con.execute("DESCRIBE SELECT * FROM read_parquet(?, union_by_name=true)", [fl]).fetchall()]
        dcol = next((c for c in ("trade_date", "cal_date", "date", "end_date", "ann_date") if c in cols), None)
        tcol = "trade_time" if "trade_time" in cols else dcol
        code = "ts_code" if "ts_code" in cols else None
        sel = ["count(*)"]
        sel += [f"min({dcol})", f"max({dcol})"] if dcol else ["NULL", "NULL"]
        sel += [f"count(DISTINCT {code})"] if code else ["NULL"]
        n, lo, hi, nc = con.execute(f"SELECT {', '.join(sel)} FROM read_parquet(?, union_by_name=true)", [fl]).fetchone()
        dups = ""
        if code and tcol and len(files) > 1:
            # 分区内去重即可（分区按日期切，不会跨分区重复）
            keys = [code, tcol] + [c for c in ("freq", "exchange", "broker", "symbol", "fut_code", "cal_date", "suspend_type") if c in cols and c != tcol]
            if ds.endswith("fut_holding"):
                keys.append("broker")
            # 逐文件统计（分区按日期切，同一键不会跨文件），避免一次性去重 35 亿行
            dups = sum(con.execute(f"SELECT count(*) - count(DISTINCT ({', '.join(keys)})) FROM read_parquet(?)", [f]).fetchone()[0] for f in fl)
        print(f"{ds:32} {n:>15,} {len(files):>6} {size:>7.2f}  {str(lo or ''):10}  {str(hi or ''):10} {nc if nc is not None else '':>7} {dups:>8}", flush=True)


if __name__ == "__main__":
    main(sys.argv[1:] or None)
