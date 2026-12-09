"""导出请求：校验 → 规范化 → 选文件 → 生成 SQL。

安全：SQL 只由经过校验的成分拼成——
  数据集与字段来自目录白名单（标识符加引号），
  代码必须匹配严格的正则，日期先解析成 date 再格式化，
  文件路径来自服务端目录扫描。
这样 DuckDB 能把代码/日期条件下推到 Parquet 行组过滤。
"""
import re
import threading
from datetime import date, timedelta

import duckdb

from . import config
from .catalog import q_ident, q_str, sql_list

CODE_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._\-]{0,31}$")
SPLITS = {"none": "不拆分（单个文件）", "year": "按年拆分（zip）", "month": "按月拆分（zip）"}


class RequestError(ValueError):
    pass


def parse_codes(raw) -> list[str]:
    if raw is None:
        return []
    items = raw if isinstance(raw, list) else re.split(r"[\s,，;；]+", str(raw))
    out, seen, bad = [], set(), []
    for c in items:
        c = str(c).strip().upper()
        if not c:
            continue
        if not CODE_RE.match(c):
            bad.append(c)
        elif c not in seen:
            seen.add(c)
            out.append(c)
    if bad:
        raise RequestError("代码格式不正确：" + "、".join(bad[:10]))
    return out


def _date(v, label: str) -> date:
    if isinstance(v, date):
        return v
    s = str(v or "").strip().replace("/", "-")
    if re.fullmatch(r"\d{8}", s):
        s = f"{s[:4]}-{s[4:6]}-{s[6:]}"
    try:
        return date.fromisoformat(s)
    except ValueError:
        raise RequestError(f"{label}格式不正确：{v!r}（应为 YYYY-MM-DD）") from None


def normalize(ds: dict, raw: dict) -> dict:
    """把网页表单或 API 的请求整理成标准形式（用于存库、执行、去重）。"""
    req: dict = {"dataset": ds["name"]}

    codes = raw.get("codes")
    all_codes = codes in (None, "", "*", ["*"]) or raw.get("all_codes")
    if ds["code_col"] and not all_codes:
        lst = parse_codes(codes)
        if not lst:
            raise RequestError("请填写代码，或勾选“全部代码”")
        if len(lst) > config.MAX_CODES:
            raise RequestError(f"代码最多 {config.MAX_CODES} 个，当前 {len(lst)} 个")
        req["codes"] = lst
    elif not ds["code_col"] and not all_codes:
        raise RequestError("该数据集没有代码列，不能按代码筛选")
    else:
        req["codes"] = None

    if ds["date_col"]:
        start = _date(raw.get("start") or ds["start"], "开始日期")
        end = _date(raw.get("end") or ds["end"], "结束日期")
        if start > end:
            raise RequestError("开始日期晚于结束日期")
        req["start"], req["end"] = start.isoformat(), end.isoformat()
    else:
        req["start"] = req["end"] = None

    names = [c["name"] for c in ds["columns"]]
    fields = raw.get("fields") or names
    if isinstance(fields, str):
        fields = [f for f in re.split(r"[\s,]+", fields) if f]
    unknown = [f for f in fields if f not in names]
    if unknown:
        raise RequestError("未知字段：" + "、".join(unknown))
    req["fields"] = [n for n in names if n in set(fields)]  # 保持原表字段顺序

    split = raw.get("split") or "none"
    if split not in SPLITS:
        raise RequestError(f"拆分方式只能是 {', '.join(SPLITS)}")
    if split != "none" and not ds["date_col"]:
        split = "none"
    req["split"] = split
    return req


def span_days(req: dict) -> int:
    if not req.get("start"):
        return 0
    return (date.fromisoformat(req["end"]) - date.fromisoformat(req["start"])).days + 1


def files_for(ds: dict, start: str | None, end: str | None) -> list[str]:
    files = ds["files"]
    if ds["partition"] == "year" and start:
        files = [f for f in files if start[:4] <= f["part"] <= end[:4]]
    elif ds["partition"] == "month" and start:
        files = [f for f in files if start[:7] <= f["part"] <= end[:7]]
    return [str(config.WAREHOUSE / f["path"]) for f in files]


def _where(ds: dict, req: dict, start: str | None, end: str | None) -> str:
    conds = []
    if req.get("codes"):
        col = q_ident(ds["code_col"])
        if len(req["codes"]) == 1:
            conds.append(f"{col} = {q_str(req['codes'][0])}")
        else:
            conds.append(f"{col} IN ({', '.join(q_str(c) for c in req['codes'])})")
    if ds["date_col"] and start:
        col = q_ident(ds["date_col"])
        nxt = (date.fromisoformat(end) + timedelta(days=1)).isoformat()
        conds.append(f"{col} >= DATE {q_str(start)} AND {col} < DATE {q_str(nxt)}")
    return " AND ".join(conds) or "TRUE"


def _source(files: list[str]) -> str:
    return f"read_parquet({sql_list(files)}, union_by_name = true)"


def count_sql(ds: dict, req: dict) -> str | None:
    files = files_for(ds, req["start"], req["end"])
    if not files:
        return None
    return f"SELECT count(*) FROM {_source(files)} WHERE {_where(ds, req, req['start'], req['end'])}"


def select_sql(ds: dict, req: dict, start: str | None, end: str | None, sort: bool) -> str | None:
    files = files_for(ds, start, end)
    if not files:
        return None
    cols = ", ".join(q_ident(f) for f in req["fields"])
    sql = f"SELECT {cols} FROM {_source(files)} WHERE {_where(ds, req, start, end)}"
    keys = [k for k in ds["sort"] if k in req["fields"]]
    if sort and keys:
        sql += " ORDER BY " + ", ".join(q_ident(k) for k in keys)
    return sql


def periods(req: dict) -> list[tuple[str, str | None, str | None]]:
    """按拆分方式切成若干段：[(标签, 起, 止)]。"""
    s, e = req["start"], req["end"]
    if not s:
        return [("all", None, None)]
    tag = lambda a, b: f"{a.replace('-', '')}_{b.replace('-', '')}"
    if req["split"] == "none":
        return [(tag(s, e), s, e)]
    out = []
    d0, d1 = date.fromisoformat(s), date.fromisoformat(e)
    cur = d0
    while cur <= d1:
        if req["split"] == "year":
            nxt = date(cur.year + 1, 1, 1)
            label = str(cur.year)
        else:
            nxt = date(cur.year + (cur.month == 12), cur.month % 12 + 1, 1)
            label = f"{cur.year}-{cur.month:02d}"
        stop = min(d1, nxt - timedelta(days=1))
        out.append((label, cur.isoformat(), stop.isoformat()))
        cur = nxt
    return out


def duck(threads: int | None = None, memory: str | None = None) -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    con.execute(f"SET threads = {int(threads or config.DUCKDB_THREADS)}")
    con.execute(f"SET memory_limit = {q_str(memory or config.DUCKDB_MEMORY)}")
    con.execute(f"SET temp_directory = {q_str(str(config.TMP_DIR))}")
    return con


def estimate(ds: dict, req: dict, timeout: float | None = None) -> dict:
    """返回 {rows, bytes}；超时返回 rows=None。字节数按数据集平均每行字节 × 字段占比估算。"""
    sql = count_sql(ds, req)
    if sql is None:
        return {"rows": 0, "bytes": 0}
    con = duck(threads=1, memory="1GB")
    timer = threading.Timer(timeout or config.ESTIMATE_TIMEOUT_S, con.interrupt)
    timer.start()
    try:
        rows = con.execute(sql).fetchone()[0]
    except duckdb.InterruptException:
        return {"rows": None, "bytes": None}
    finally:
        timer.cancel()
        con.close()
    per_row = ds["bytes"] / ds["rows"] if ds["rows"] else 0
    frac = len(req["fields"]) / max(1, len(ds["columns"]))
    return {"rows": rows, "bytes": int(rows * per_row * frac)}
