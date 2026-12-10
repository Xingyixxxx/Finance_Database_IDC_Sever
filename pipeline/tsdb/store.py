"""存储：字段规范化 → 暂存批次 → 用 DuckDB 合并进分区文件（去重、排序、zstd 压缩）。

存储规范（服务器端导出也按此约定）：
- 字段名、单位与 Tushare 接口原样一致，不做换算。
- YYYYMMDD 日期列 → date 类型；分钟线 trade_time → timestamp（交易所当地时间，不带时区）。
- 分钟线额外带 trade_date（所属交易日，期货夜盘归到下一交易日）。
- 分区：partition='none' 单文件；'year' → <dataset>/2026.parquet；'month' → <dataset>/2026/2026-12.parquet
"""
import logging
import os
import sqlite3
import threading
import time
from datetime import date, datetime, timedelta
from pathlib import Path

import duckdb
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from . import config

log = logging.getLogger("tsdb")


# ---------------------------------------------------------------- 规范化
INT_COLS = {"is_open"}


def to_table(df: pd.DataFrame) -> pa.Table:
    df = df.copy()
    date_cols = []
    for c in df.columns:
        s = df[c]
        if c == "trade_time":
            df[c] = pd.to_datetime(s)
            continue
        if not (c.endswith("date") or c in ("cal_date",)):
            continue
        if pd.api.types.is_datetime64_any_dtype(s):
            date_cols.append(c)
            continue
        if not (pd.api.types.is_object_dtype(s) or pd.api.types.is_string_dtype(s)):
            continue
        st = s.astype("string")
        valid = st.notna() & (st.str.len() > 0)
        if valid.any() and st[valid].str.fullmatch(r"\d{8}").all():
            df[c] = pd.to_datetime(st.where(valid), format="%Y%m%d", errors="coerce")
            date_cols.append(c)
        elif valid.any() and st[valid].str.fullmatch(r"\d{4}-\d{2}-\d{2}( 00:00:00)?").all():
            df[c] = pd.to_datetime(st.where(valid).str.slice(0, 10), format="%Y-%m-%d", errors="coerce")
            date_cols.append(c)
        elif not valid.any():
            df[c] = pd.Series(pd.NaT, index=df.index, dtype="datetime64[ns]")
            date_cols.append(c)
    t = pa.Table.from_pandas(df, preserve_index=False)
    for c in date_cols:
        i = t.schema.get_field_index(c)
        t = t.set_column(i, c, pc.cast(t[c], pa.date32()))
    # pandas 对无缺失的数值列推断为 int64、有缺失时为 float64，跨批次类型会漂移；
    # 除日历标志外，整数列一律存 float64（与 Tushare 文档的 float 类型一致）
    for i, f in enumerate(t.schema):
        if pa.types.is_integer(f.type) and f.name not in INT_COLS:
            t = t.set_column(i, f.name, pc.cast(t[f.name], pa.float64()))
    # 整列为空时 pandas 推断成 null 类型，跨文件合并会冲突；统一按字符串存
    for i, f in enumerate(t.schema):
        if pa.types.is_null(f.type):
            t = t.set_column(i, f.name, pc.cast(t[f.name], pa.string()))
    if "trade_time" in t.column_names:
        i = t.schema.get_field_index("trade_time")
        t = t.set_column(i, "trade_time", pc.cast(t["trade_time"], pa.timestamp("ms")))
    # 去掉 pandas 元数据，避免读回时被当成索引
    return t.replace_schema_metadata(None)


def partition_keys(t: pa.Table, partition: str, date_col: str):
    if partition == "none":
        return pa.array(["_all"] * t.num_rows)
    col = t[date_col]
    if pa.types.is_timestamp(col.type):
        col = pc.cast(col, pa.date32())
    y = pc.cast(pc.year(col), pa.string())
    if partition == "year":
        return y
    m = pc.utf8_lpad(pc.cast(pc.month(col), pa.string()), 2, "0")
    return pc.binary_join_element_wise(y, "/", y, "-", m, "")


def target_path(name: str, part: str) -> Path:
    if part == "_all":
        return config.WH / f"{name}.parquet"
    return config.WH / name / f"{part}.parquet"


def sweep_appledouble(root: Path | None = None):
    """exFAT 上 macOS 会给每个文件生成 ._xxx 伴随文件（只存扩展属性），会被 *.parquet 通配误读，统一删除。"""
    n = 0
    for dirpath, dirnames, filenames in os.walk(root or config.WH):
        for f in filenames:
            if f.startswith("._"):
                try:
                    os.remove(os.path.join(dirpath, f))
                    n += 1
                except FileNotFoundError:
                    pass
    return n


# ---------------------------------------------------------------- 暂存
_seq_lock = threading.Lock()
_seq = [0]


def stage(name: str, t: pa.Table, partition: str, date_col: str) -> set[str]:
    if t.num_rows == 0:
        return set()
    keys = partition_keys(t, partition, date_col)
    parts = set()
    for part in pc.unique(keys).to_pylist():
        if part is None:
            raise ValueError(f"{name}: {date_col} 有空值，无法分区")
        sub = t.filter(pc.equal(keys, part))
        d = config.STAGING / name / part.replace("/", "__")
        d.mkdir(parents=True, exist_ok=True)
        with _seq_lock:
            _seq[0] += 1
            fn = d / f"{time.time_ns()}_{_seq[0]:06d}.parquet"
        pq.write_table(sub, fn, compression="zstd")
        parts.add(part)
    return parts


def staged_parts(name: str) -> list[str]:
    d = config.STAGING / name
    if not d.exists():
        return []
    return sorted(p.name.replace("__", "/") for p in d.iterdir()
                  if p.is_dir() and any(f.suffix == ".parquet" and not f.name.startswith("._") for f in p.iterdir()))


# ---------------------------------------------------------------- 合并
def _duck():
    con = duckdb.connect()
    con.execute(f"SET temp_directory='{config.TMP}'")
    con.execute(f"SET memory_limit='{config.DUCKDB_MEMORY}'")
    con.execute(f"SET threads={config.DUCKDB_THREADS}")
    con.execute("SET preserve_insertion_order=false")
    return con


def _q(s: str) -> str:
    return "'" + s.replace("'", "''") + "'"


CHUNK_ROWS = int(os.environ.get("TSDB_MERGE_CHUNK_ROWS", 4_000_000))


def _chunks(con, files: list[str], unit: list[str], sort: list[str]) -> list[str]:
    """返回 WHERE 条件列表：总行数不大时只有一段；否则按排序首列切成相邻区间。
    只有排序首列属于 unit 时才能切（同一 unit 不会跨段）。"""
    rows = sum(pq.ParquetFile(f).metadata.num_rows for f in files)
    c = sort[0]
    if rows <= CHUNK_ROWS or c not in unit:
        return ["TRUE"]
    flist = "[" + ", ".join(_q(f) for f in files) + "]"
    counts = con.execute(f"SELECT {c}, count(*) FROM read_parquet({flist}, union_by_name=true) "
                         f"WHERE {c} IS NOT NULL GROUP BY 1 ORDER BY 1").fetchall()
    out, lo, n = [], None, 0
    for v, k in counts:
        if lo is None:
            lo = v
        n += k
        if n >= CHUNK_ROWS:
            out.append((lo, v))
            lo, n = None, 0
    if lo is not None:
        out.append((lo, counts[-1][0]))
    lit = lambda v: _q(str(v)) if isinstance(v, str) else f"'{v}'" if hasattr(v, "isoformat") else str(v)
    return [f"{c} BETWEEN {lit(a)} AND {lit(b)}" for a, b in out] + [f"{c} IS NULL"]


def _merge(con, old: list[str], staged: list[str], unit: list[str], sort: list[str], mode: str,
           where: str, out: Path):
    u = ", ".join(unit)
    slist = "[" + ", ".join(_q(f) for f in staged) + "]"
    if mode == "replace_unit":
        # 同一 unit 只保留最新一批；上游偶有整行重复，顺带去掉
        fresh = f"""
          SELECT DISTINCT * EXCLUDE (filename, __p) FROM (
            SELECT s.*, prio.__p FROM read_parquet({slist}, union_by_name=true, filename=true) s
            JOIN prio USING (filename) WHERE {where}
          ) QUALIFY __p = max(__p) OVER (PARTITION BY {u})"""
    else:
        # 每个主键只留最新一行，结果已无重复行，不必再 DISTINCT
        fresh = f"""
          SELECT * EXCLUDE (filename, __p) FROM (
            SELECT s.*, prio.__p FROM read_parquet({slist}, union_by_name=true, filename=true) s
            JOIN prio USING (filename) WHERE {where}
          ) QUALIFY row_number() OVER (PARTITION BY {u} ORDER BY __p DESC) = 1"""
    if old:
        # 已有文件本身已去重：用反连接去掉被新数据覆盖的 unit，流式处理，不对整月数据开窗
        on = " AND ".join(f"t.{c} IS NOT DISTINCT FROM k.{c}" for c in unit)
        body = f"""
          SELECT t.* FROM (SELECT * FROM read_parquet({_q(old[0])}) WHERE {where}) t
          ANTI JOIN (SELECT DISTINCT {u} FROM read_parquet({slist}, union_by_name=true) WHERE {where}) k ON {on}
          UNION ALL BY NAME
          {fresh}"""
    else:
        body = fresh
    con.execute(f"""
        COPY (SELECT * FROM ({body}) ORDER BY {", ".join(sort)})
        TO {_q(str(out))} (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 500000)""")


def compact(name: str, unit: list[str], sort: list[str], mode: str = "replace_unit", parts=None):
    """把暂存批次合并进目标分区文件。
    mode='replace_unit': 同一 unit（如 trade_date）以最新一批为准，整组替换；
    mode='key'        : 以 unit 为主键去重，后来的覆盖先前的。
    两种模式都会去掉完全相同的行（上游偶有整行重复，如 us_daily）。
    """
    parts = parts or staged_parts(name)
    for part in parts:
        sdir = config.STAGING / name / part.replace("/", "__")
        staged = sorted(str(f) for f in sdir.iterdir() if f.suffix == ".parquet" and not f.name.startswith("._"))
        if not staged:
            continue
        target = target_path(name, part)
        target.parent.mkdir(parents=True, exist_ok=True)
        tmp = target.with_name(target.name + ".tmp")
        con = _duck()
        con.execute("CREATE TEMP TABLE prio(filename VARCHAR, __p INTEGER)")
        con.executemany("INSERT INTO prio VALUES (?, ?)", [(f, i) for i, f in enumerate(staged)])
        old = [str(target)] if target.exists() else []
        chunks = _chunks(con, old + staged, unit, sort)
        if len(chunks) == 1:
            _merge(con, old, staged, unit, sort, mode, chunks[0], tmp)
        else:
            # 量大时按排序首列（如 ts_code）切成连续区间分别合并，再按顺序拼接，内存占用与总量无关
            outs = []
            try:
                for i, where in enumerate(chunks):
                    out = tmp.with_name(f"{tmp.name}.{i:03d}")
                    outs.append(out)
                    _merge(con, old, staged, unit, sort, mode, where, out)
                con.execute("SET preserve_insertion_order=true")
                con.execute(f"COPY (SELECT * FROM read_parquet([{', '.join(_q(str(o)) for o in outs)}])) "
                            f"TO {_q(str(tmp))} (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 500000)")
            finally:
                for o in outs:
                    o.unlink(missing_ok=True)
        con.close()
        os.replace(tmp, target)
        for f in staged:
            os.remove(f)
        for f in sdir.glob("._*"):
            f.unlink(missing_ok=True)
        try:
            sdir.rmdir()
        except OSError:
            pass
        log.info("合并 %s/%s ← %d 个批次", name, part, len(staged))
    sweep_appledouble(config.WH / name if (config.WH / name).is_dir() else config.WH / name.split("/")[0])


def write_snapshot(name: str, t: pa.Table, sort: list[str] | None = None):
    target = target_path(name, "_all")
    target.parent.mkdir(parents=True, exist_ok=True)
    if sort:
        t = t.sort_by([(c, "ascending") for c in sort if c in t.column_names])
    tmp = target.with_name(target.name + ".tmp")
    pq.write_table(t, tmp, compression="zstd")
    os.replace(tmp, target)
    sweep_appledouble(target.parent)
    log.info("快照 %s：%d 行", name, t.num_rows)


# ---------------------------------------------------------------- 任务状态
class State:
    def __init__(self):
        self.lock = threading.Lock()
        self.db = sqlite3.connect(config.STATE_DB, check_same_thread=False)
        self.db.execute("""CREATE TABLE IF NOT EXISTS tasks(
            ds TEXT, key TEXT, rows INTEGER, status TEXT, msg TEXT, ts TEXT, PRIMARY KEY(ds, key))""")
        self.db.commit()

    def finished(self, ds: str) -> set[str]:
        with self.lock:
            cur = self.db.execute("SELECT key FROM tasks WHERE ds=? AND status IN ('done','fail')", (ds,))
            return {r[0] for r in cur}

    def mark(self, ds: str, items: list[tuple[str, int, str, str]]):
        now = datetime.now().isoformat(timespec="seconds")
        with self.lock:
            self.db.executemany("INSERT OR REPLACE INTO tasks VALUES (?,?,?,?,?,?)",
                                [(ds, k, n, st, msg, now) for k, n, st, msg in items])
            self.db.commit()

    def summary(self):
        with self.lock:
            return self.db.execute("""SELECT ds, status, count(*), sum(rows) FROM tasks
                                      GROUP BY ds, status ORDER BY ds, status""").fetchall()


# ---------------------------------------------------------------- 交易日
_cal_cache: dict[str, list[date]] = {}


def trade_dates(exchange: str = "SSE") -> list[date]:
    if exchange not in _cal_cache:
        if exchange in ("HK", "US"):
            t = pq.read_table(config.WH / "meta" / f"{exchange.lower()}_tradecal.parquet").to_pandas()
        else:
            t = pq.read_table(config.WH / "meta" / "trade_cal.parquet").to_pandas()
            t = t[t.exchange == exchange]
        t = t[t.is_open.astype(int) == 1]
        _cal_cache[exchange] = sorted(set(t.cal_date.tolist()))
    return _cal_cache[exchange]


def dates_between(exchange: str, start: date, end: date) -> list[date]:
    return [d for d in trade_dates(exchange) if start <= d <= end]


def bar_trade_date(tt: pd.Series, exchange: str = "SHFE") -> pd.Series:
    """分钟线所属交易日：18 点后与凌晨 4 点前的夜盘归入下一交易日。"""
    import bisect
    cal = trade_dates(exchange)
    d = tt.dt.normalize()
    hour = tt.dt.hour
    out = d.dt.date
    night = (hour >= 18) | (hour < 4)
    if night.any():
        base = d[night] - pd.to_timedelta((hour[night] < 4).astype(int), unit="D")

        def nxt(x):
            i = bisect.bisect_right(cal, x.date())
            return cal[i] if i < len(cal) else x.date() + timedelta(days=1)
        out = out.copy()
        out[night] = base.map(nxt)
    return pd.to_datetime(out)
